import json

import httpx
import pytest
from test_openf1 import FakeOpenF1, fixture
from test_pipeline import EXPECTED_COUNTS, RACE

from f1_ingest.openf1 import ENDPOINTS
from f1_ingest.sinks.gcs import GcsSink, data_name, marker_name, ndjson

KEY = 9472
SEASON = 2024
PREFIX = f"raw/source=openf1/endpoint=%s/season={SEASON}/session_key={KEY}/data.json"


class FakeObjectStore:
    """In-memory bucket. `puts` keeps the order of writes, which the marker rule depends on."""

    def __init__(self, fail_on: str | None = None) -> None:
        self.objects: dict[str, bytes] = {}
        self.content_types: dict[str, str] = {}
        self.puts: list[str] = []
        self.fail_on = fail_on

    def put(self, name: str, data: bytes, content_type: str) -> None:
        if self.fail_on and self.fail_on in name:
            raise OSError(f"upload of {name} failed")
        self.objects[name] = data  # replaces the whole object, like GCS
        self.content_types[name] = content_type
        self.puts.append(name)

    def list_names(self, prefix: str) -> list[str]:
        return sorted(name for name in self.objects if name.startswith(prefix))


def load(store: FakeObjectStore, api: FakeOpenF1 | None = None, run_id: str = "run-1") -> None:
    with (api or FakeOpenF1()).client(max_retries=1) as client:
        GcsSink(store).load_session(RACE, client, run_id)


def lines(store: FakeObjectStore, endpoint: str) -> list[str]:
    return store.objects[PREFIX % endpoint].decode().splitlines()


def test_object_names_carry_the_hive_keys() -> None:
    assert data_name("laps", SEASON, KEY) == (
        "raw/source=openf1/endpoint=laps/season=2024/session_key=9472/data.json"
    )
    assert marker_name(SEASON, KEY) == "markers/source=openf1/season=2024/session_key=9472.json"


def test_one_object_per_endpoint_with_one_record_per_line() -> None:
    store = FakeObjectStore()
    load(store)
    for endpoint in ENDPOINTS:
        assert len(lines(store, endpoint)) == EXPECTED_COUNTS[endpoint]
        assert store.content_types[PREFIX % endpoint] == "application/x-ndjson"


def test_lines_are_the_api_records_unchanged() -> None:
    store = FakeObjectStore()
    load(store)
    for endpoint in ("drivers", "laps", "stints", "pit"):
        assert [json.loads(line) for line in lines(store, endpoint)] == fixture(endpoint)
    assert [json.loads(line) for line in lines(store, "sessions")] == [RACE]


def test_non_ascii_survives_and_newlines_do_not_split_a_record() -> None:
    records = [{"full_name": "Sergio Pérez", "note": "a\nb", "team": "Haas — 日本"}]
    data = ndjson(records)
    assert data.decode("utf-8").count("\n") == 1  # only the line terminator
    assert "Pérez" in data.decode("utf-8")
    assert json.loads(data) == records[0]


def test_unknown_fields_are_kept_so_schema_drift_lands_in_the_raw_zone() -> None:
    api = FakeOpenF1(
        {"pit": [httpx.Response(200, json=[{"session_key": KEY, "lane_duration": 21.5}])]}
    )
    store = FakeObjectStore()
    load(store, api)
    assert json.loads(lines(store, "pit")[0]) == {"session_key": KEY, "lane_duration": 21.5}


def test_endpoint_without_records_writes_an_empty_object() -> None:
    api = FakeOpenF1({"pit": [httpx.Response(404, json={"detail": "No results found."})]})
    store = FakeObjectStore()
    load(store, api)
    assert store.objects[PREFIX % "pit"] == b""
    assert json.loads(store.objects[marker_name(SEASON, KEY)])["counts"]["pit"] == 0


def test_rerun_overwrites_the_same_objects_and_keeps_the_counts() -> None:
    store = FakeObjectStore()
    load(store)
    names = set(store.objects)
    load(store, run_id="run-2")
    assert set(store.objects) == names
    assert len(store.objects) == len(ENDPOINTS) + 1  # five endpoints and the marker
    assert {e: len(lines(store, e)) for e in ENDPOINTS} == EXPECTED_COUNTS


def test_rerun_with_fewer_records_leaves_no_stale_lines() -> None:
    store = FakeObjectStore()
    load(store)
    few = [r for r in fixture("laps") if r["lap_number"] <= 3]
    load(store, FakeOpenF1({"laps": [httpx.Response(200, json=few)]}), run_id="run-2")
    assert [json.loads(line) for line in lines(store, "laps")] == few


def test_marker_is_written_last_and_describes_the_run() -> None:
    store = FakeObjectStore()
    load(store, run_id="run-7")
    assert store.puts[-1] == marker_name(SEASON, KEY)
    assert store.puts[:-1] == [PREFIX % e for e in ENDPOINTS]
    marker = json.loads(store.objects[marker_name(SEASON, KEY)])
    assert marker["run_id"] == "run-7"
    assert marker["session_key"] == KEY
    assert marker["counts"] == EXPECTED_COUNTS
    assert marker["written_at"]


def test_marker_is_not_written_when_an_endpoint_fails() -> None:
    api = FakeOpenF1({"stints": [httpx.Response(503)] * 3})
    store = FakeObjectStore()
    with pytest.raises(Exception, match="503|status"):
        load(store, api)
    assert marker_name(SEASON, KEY) not in store.objects
    assert PREFIX % "laps" in store.objects  # data of the failed attempt stays until overwritten


def test_marker_is_not_written_when_an_upload_fails() -> None:
    store = FakeObjectStore(fail_on="endpoint=pit")
    with pytest.raises(OSError):
        load(store)
    assert marker_name(SEASON, KEY) not in store.objects


def test_marker_is_not_under_the_raw_prefix_of_any_endpoint() -> None:
    # An external table reads everything below raw/source=.../endpoint=...; markers must not.
    assert not marker_name(SEASON, KEY).startswith("raw/")
