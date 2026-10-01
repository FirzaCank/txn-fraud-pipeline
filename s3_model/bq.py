"""Run the SQL files and load local files into BigQuery. The project always comes from a flag, never from git."""

import argparse
import csv
import json
from pathlib import Path
from string import Template

from google.api_core.exceptions import BadRequest
from google.cloud import bigquery

from common.normalize import normalize_account_id
from s2_transform.logic import account_token
from s2_transform.transforms import load_token_key

LOCATION = "asia-southeast2"
ROOT = Path(__file__).resolve().parent.parent
MAX_ROW_CHANGE = 0.10


def datasets(prefix):
    return {"curated": f"{prefix}_curated", "reporting": f"{prefix}_reporting"}


def render(path, project, prefix, **extra):
    return Template((ROOT / path).read_text()).substitute(
        project=project, location=LOCATION, **datasets(prefix), **extra
    )


def run_sql(client, sql, dry_run=False):
    config = bigquery.QueryJobConfig(dry_run=dry_run, use_query_cache=False)
    job = client.query(sql, location=LOCATION, job_config=config)
    return job if dry_run else job.result()


def table(project, prefix, name):
    return f"{project}.{datasets(prefix)['curated']}.{name}"


def load_json_rows(client, table_id, rows):
    if not rows:
        return 0
    config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND", source_format="NEWLINE_DELIMITED_JSON")
    client.load_table_from_json(rows, table_id, job_config=config, location=LOCATION).result()
    return len(rows)


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def load_customer_folder(client, project, prefix, folder, token_key):
    """Load every customer/dt=YYYY-MM-DD/accounts.csv not loaded yet. Adds the same token as the pipeline (D17)."""
    source = table(project, prefix, "customer_snapshot_source")
    loaded = {row.dt.isoformat() for row in run_sql(client, f"SELECT DISTINCT dt FROM `{source}`")}
    count = 0
    for path in sorted(Path(folder).glob("dt=*/accounts.csv")):
        dt = path.parent.name.removeprefix("dt=")
        if dt not in loaded:
            rows = [
                {"dt": dt, **row, "account_token": token(row.get("account_id"), token_key)} for row in read_csv(path)
            ]
            count += load_json_rows(client, source, rows)
    return count


def token(raw_account_id, key):
    account_id = normalize_account_id(raw_account_id)
    return account_token(account_id, key) if account_id else None


def run_customer_load(client, project, prefix, override_dt=None, max_runs=50):
    """Run the load script until nothing is pending. Failed files are logged by the script and do not stop the loop."""
    sql = render(
        "s3_model/customer_load.sql",
        project,
        prefix,
        override_dt=f"DATE '{override_dt}'" if override_dt else "NULL",
        max_row_change=MAX_ROW_CHANGE,
    )
    log_table = table(project, prefix, "customer_load_log")
    errors = []
    for _ in range(1 if override_dt else max_runs):
        before = next(iter(run_sql(client, f"SELECT COUNT(*) AS n FROM `{log_table}`"))).n
        try:
            run_sql(client, sql)
        except BadRequest as e:
            errors.append(e.message)
        after = next(iter(run_sql(client, f"SELECT COUNT(*) AS n FROM `{log_table}`"))).n
        if after == before:
            break
    return errors


def load_fact_file(client, project, prefix, path):
    """Load pipeline output (fact.ndjson). The JSON column needs an object, the pipeline wrote it as text."""
    rows = [json.loads(line) for line in Path(path).read_text().splitlines()]
    for row in rows:
        row["details"] = json.loads(row["details"]) if row.get("details") else None
    return load_json_rows(client, table(project, prefix, "fact_transactions"), rows)


def load_ndjson_file(client, project, prefix, name, path):
    rows = [json.loads(line) for line in Path(path).read_text().splitlines()]
    return load_json_rows(client, table(project, prefix, name), rows)


def load_blacklist_snapshot(client, project, prefix, path):
    """gs:// paths load straight from GCS, local paths are sent as rows."""
    table_id = table(project, prefix, "blacklist_snapshots")
    if not str(path).startswith("gs://"):
        return load_json_rows(client, table_id, read_csv(path))
    config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND", source_format="CSV", skip_leading_rows=1)
    job = client.load_table_from_uri(str(path), table_id, job_config=config, location=LOCATION)
    job.result()
    return job.output_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=["apply", "load-customers", "load-fact", "load-dlq", "load-blacklist", "checks", "query"]
    )
    parser.add_argument("--project", required=True)
    parser.add_argument("--prefix", default="txn_demo")
    parser.add_argument("--path", help="file or folder for load-* commands, SQL file for query")
    parser.add_argument("--override-dt", help="accept a failed customer snapshot (skips only the row count rule)")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--token-key-ref", help="load-customers: secret:<version> or key file, same key as the pipeline"
    )
    args = parser.parse_args()
    client = bigquery.Client(project=args.project)
    p, x = args.project, args.prefix

    if args.command == "apply":
        run_sql(client, render("s3_model/ddl.sql", p, x))
        run_sql(client, render("s3_model/views.sql", p, x))
        print("tables and views ready")
    elif args.command == "load-customers":
        print("source rows loaded:", load_customer_folder(client, p, x, args.path, load_token_key(args.token_key_ref)))
        for error in run_customer_load(client, p, x, args.override_dt):
            print("load problem:", error)
        for row in run_sql(client, f"SELECT * FROM `{table(p, x, 'customer_load_log')}` ORDER BY loaded_at"):
            print(dict(row))
    elif args.command == "load-fact":
        print("fact rows loaded:", load_fact_file(client, p, x, args.path))
    elif args.command == "load-dlq":
        print("dlq rows loaded:", load_ndjson_file(client, p, x, "txn_dlq", args.path))
    elif args.command == "load-blacklist":
        print("blacklist rows loaded:", load_blacklist_snapshot(client, p, x, args.path))
    elif args.command == "checks":
        run_sql(client, render("s3_model/checks.sql", p, x))
        print("all checks passed")
    elif args.command == "query":
        sql = render(args.path, p, x)
        if args.dry_run:
            print("bytes processed:", run_sql(client, sql, dry_run=True).total_bytes_processed)
        else:
            for row in run_sql(client, sql):
                print(dict(row))


if __name__ == "__main__":
    main()
