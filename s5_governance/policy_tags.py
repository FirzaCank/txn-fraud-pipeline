"""Column-level security (D17): one policy tag on restricted columns. Risk reads clear values, everyone else is denied.

No masking (nullify) rule: BigQuery refuses masking on clustering columns, and account_id is the first cluster column.
BI gets the token instead (bi_transactions).

apply: taxonomy + tag + reader IAM + tags on columns + BI dataset access. Safe to rerun.
prove: runs as the BI service account and prints what BI can and cannot see.
"""

import argparse

import google.auth
from google.api_core.exceptions import Forbidden
from google.auth import impersonated_credentials
from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery

from s3_model import bq

TAXONOMY = "txn_demo_sensitivity"
TAG = "restricted"
RESTRICTED = {
    "fact_transactions": ["account_id", "blacklist_reason", "details"],
    "dim_account": ["account_id", "credit_score"],
    "customer_snapshot_source": ["account_id", "credit_score"],
    "blacklist_snapshots": ["account_id", "blacklist_reason"],
    "txn_dlq": ["account_id", "raw_payload"],
}
CATALOG = "https://datacatalog.googleapis.com/v1"


def call(session, method, url, body=None):
    response = session.request(method, url, json=body)
    response.raise_for_status()
    return response.json()


def ensure_tag(session, project):
    parent = f"{CATALOG}/projects/{project}/locations/{bq.LOCATION}/taxonomies"
    found = [t for t in call(session, "GET", parent).get("taxonomies", []) if t["displayName"] == TAXONOMY]
    taxonomy = (
        found[0]
        if found
        else call(
            session, "POST", parent, {"displayName": TAXONOMY, "activatedPolicyTypes": ["FINE_GRAINED_ACCESS_CONTROL"]}
        )
    )
    tags_url = f"{CATALOG}/{taxonomy['name']}/policyTags"
    found = [t for t in call(session, "GET", tags_url).get("policyTags", []) if t["displayName"] == TAG]
    return (found[0] if found else call(session, "POST", tags_url, {"displayName": TAG}))["name"]


def grant(session, base, resource, role, member):
    policy = call(session, "POST", f"{base}/{resource}:getIamPolicy", {})
    bindings = policy.setdefault("bindings", [])
    binding = next((b for b in bindings if b["role"] == role), None)
    if binding is None:
        bindings.append({"role": role, "members": [member]})
    elif member not in binding["members"]:
        binding["members"].append(member)
    else:
        return
    call(session, "POST", f"{base}/{resource}:setIamPolicy", {"policy": policy})


def tag_columns(client, project, prefix, tag):
    for name, columns in RESTRICTED.items():
        table = client.get_table(bq.table(project, prefix, name))
        schema = []
        for field in table.schema:
            api = field.to_api_repr()
            if field.name in columns:
                api["policyTags"] = {"names": [tag]}
            schema.append(bigquery.SchemaField.from_api_repr(api))
        table.schema = schema
        client.update_table(table, ["schema"])


def bi_dataset_access(client, project, prefix, bi_email):
    """BI reads only the reporting dataset. The reporting views read curated as an authorized dataset."""
    names = bq.datasets(prefix)
    reporting = client.get_dataset(f"{project}.{names['reporting']}")
    viewer = bigquery.AccessEntry("READER", "userByEmail", bi_email)
    if viewer not in reporting.access_entries:
        reporting.access_entries = [*reporting.access_entries, viewer]
        client.update_dataset(reporting, ["access_entries"])
    curated = client.get_dataset(f"{project}.{names['curated']}")
    authorized = bigquery.AccessEntry(
        None,
        "dataset",
        {"dataset": {"projectId": project, "datasetId": names["reporting"]}, "targetTypes": ["VIEWS"]},
    )
    if authorized not in curated.access_entries:
        curated.access_entries = [*curated.access_entries, authorized]
        client.update_dataset(curated, ["access_entries"])


def apply(project, prefix, risk_member, bi_email):
    credentials, _ = google.auth.default()
    session = AuthorizedSession(credentials)
    tag = ensure_tag(session, project)
    grant(session, CATALOG, tag, "roles/datacatalog.categoryFineGrainedReader", risk_member)
    client = bigquery.Client(project=project)
    tag_columns(client, project, prefix, tag)
    bi_dataset_access(client, project, prefix, bi_email)
    print("policy tag:", tag)


def prove(project, prefix, bi_email):
    source, _ = google.auth.default()
    credentials = impersonated_credentials.Credentials(
        source_credentials=source,
        target_principal=bi_email,
        target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
    )
    client = bigquery.Client(project=project, credentials=credentials)
    names = bq.datasets(prefix)
    week = "event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)"
    reporting, curated = f"{project}.{names['reporting']}", f"{project}.{names['curated']}"
    checks = {
        "BI view": f"SELECT account_token, branch_location, amount FROM `{reporting}.bi_transactions` WHERE {week}",
        "risk view as BI": (
            "SELECT account_id, account_token, blacklist_reason, credit_score, TO_JSON_STRING(details) AS details "
            f"FROM `{reporting}.v_transactions_enriched` WHERE {week} AND is_blacklisted"
        ),
        "fact table as BI": f"SELECT account_id FROM `{curated}.fact_transactions` WHERE {week}",
    }
    for label, sql in checks.items():
        try:
            print(f"{label}: {dict(next(iter(bq.run_sql(client, sql + ' LIMIT 1'))))}")
        except Forbidden as error:
            print(f"{label}: denied ({error.errors[0]['message'][:120]})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["apply", "prove"])
    parser.add_argument("--project", required=True)
    parser.add_argument("--prefix", default="txn_demo")
    parser.add_argument("--risk-member", help="principal that reads clear values, e.g. group:risk@...")
    parser.add_argument("--bi-email", required=True, help="BI service account email")
    args = parser.parse_args()
    if args.command == "apply":
        if not args.risk_member:
            parser.error("apply needs --risk-member")
        apply(args.project, args.prefix, args.risk_member, args.bi_email)
    else:
        prove(args.project, args.prefix, args.bi_email)


if __name__ == "__main__":
    main()
