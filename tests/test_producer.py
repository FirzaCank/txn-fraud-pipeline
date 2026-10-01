from s1_ingestion.producer import read_lines


def test_read_lines_keeps_bytes_and_skips_blank(tmp_path):
    path = tmp_path / "tx.ndjson"
    path.write_bytes(b'{"a": 1}\n\n   \n{"broken": \r\n{"b": 1200.00}')
    assert read_lines(path) == [b'{"a": 1}', b'{"broken": ', b'{"b": 1200.00}']
