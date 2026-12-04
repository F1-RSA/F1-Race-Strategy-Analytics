"""The BigQuery external tables (terraform/) must fit the objects the GCS sink writes.

BigQuery is not reachable in CI, so these tests check the contract offline: the schema files
against the recorded API records, and the Terraform paths against `data_name`.
"""

import json
import re
from pathlib import Path

import pytest
from test_openf1 import fixture

from f1_ingest.openf1 import ENDPOINTS
from f1_ingest.sinks.gcs import data_name

TERRAFORM = Path(__file__).resolve().parents[2] / "terraform"
PARTITION_KEYS = {"season", "session_key"}
# Fields deliberately not in the schema, skipped through ignore_unknown_values.
# segments_sector_*: arrays with NULL elements, which a BigQuery REPEATED column cannot hold.
IGNORED = {"session_key", "segments_sector_1", "segments_sector_2", "segments_sector_3"}
BQ_TYPES = {"STRING": (str,), "INTEGER": (int,), "FLOAT": (int, float), "BOOLEAN": (bool,)}


def schema(endpoint: str) -> list[dict]:
    return json.loads((TERRAFORM / "schemas" / f"openf1_{endpoint}.json").read_text("utf-8"))


def records(endpoint: str) -> list[dict]:
    return fixture(endpoint)


def test_every_endpoint_has_a_schema_file_and_nothing_else():
    files = {p.stem for p in (TERRAFORM / "schemas").glob("openf1_*.json")}
    assert files == {f"openf1_{e}" for e in ENDPOINTS}


def test_terraform_defines_one_table_per_endpoint():
    tf = (TERRAFORM / "external_tables.tf").read_text("utf-8")
    listed = re.search(r"openf1_endpoints\s*=\s*\[([^\]]*)\]", tf)
    assert listed, "openf1_endpoints not found in external_tables.tf"
    assert tuple(re.findall(r'"(\w+)"', listed.group(1))) == ENDPOINTS


def test_terraform_paths_match_the_objects_of_the_sink():
    tf = (TERRAFORM / "external_tables.tf").read_text("utf-8")
    assert '"gs://${google_storage_bucket.raw.name}/raw/source=openf1/endpoint="' in tf
    assert "/{season:INTEGER}/{session_key:INTEGER}" in tf
    # The layout the URI prefix expects: <prefix><endpoint>/season=<int>/session_key=<int>/<file>
    for endpoint in ENDPOINTS:
        name = data_name(endpoint, 2024, 9472)
        assert re.fullmatch(
            rf"raw/source=openf1/endpoint={endpoint}/season=\d+/session_key=\d+/[^/]+", name
        )


@pytest.mark.parametrize("endpoint", ENDPOINTS)
def test_schema_has_no_partition_key_and_valid_columns(endpoint):
    columns = schema(endpoint)
    names = [c["name"] for c in columns]
    assert len(names) == len(set(names))
    assert not PARTITION_KEYS & set(names)
    for column in columns:
        assert column["type"] in BQ_TYPES
        assert column["mode"] == "NULLABLE"


@pytest.mark.parametrize("endpoint", ENDPOINTS)
def test_every_api_field_is_a_column_or_deliberately_ignored(endpoint):
    names = {c["name"] for c in schema(endpoint)}
    fields = {k for r in records(endpoint) for k in r}
    assert fields - names <= IGNORED, f"field not in the schema: {fields - names - IGNORED}"
    assert names <= fields, f"column the API does not send: {names - fields}"


@pytest.mark.parametrize("endpoint", ENDPOINTS)
def test_every_recorded_value_fits_its_column_type(endpoint):
    types = {c["name"]: c["type"] for c in schema(endpoint)}
    for record in records(endpoint):
        for field, value in record.items():
            if field not in types or value is None:
                continue
            allowed = BQ_TYPES[types[field]]
            # bool is a subclass of int in Python; JSON true must not pass as a number.
            ok = isinstance(value, allowed) and (
                types[field] == "BOOLEAN" or not isinstance(value, bool)
            )
            assert ok, f"{endpoint}.{field}={value!r} does not fit {types[field]}"


def test_segments_are_ignored_because_they_contain_null_elements():
    laps = records("laps")
    assert any(None in (r.get("segments_sector_1") or []) for r in laps)
