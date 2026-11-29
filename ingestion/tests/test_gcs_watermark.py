from datetime import UTC, datetime

import httpx
from test_gcs_sink import KEY, PREFIX, FakeObjectStore
from test_openf1 import FakeOpenF1
from test_pipeline import EXPECTED_COUNTS, RACE, session

from f1_ingest.openf1 import ENDPOINTS
from f1_ingest.pipeline import run
from f1_ingest.sinks.gcs import GcsSink, marker_name

NOW = datetime(2024, 12, 1, tzinfo=UTC)
# The fixture session plus a second finished race of the same season; its endpoints have no
# fixtures, so the fake API answers "no results" and it loads as five empty objects.
SECOND = session(1, 2, "2024-03-16") | {"year": 2024}


def do_run(
    store: FakeObjectStore, api: FakeOpenF1 | None = None, sessions=None, mode="incremental"
):
    with (api or FakeOpenF1()).client(max_retries=1) as client:
        return run(
            sessions or [RACE],
            client=client,
            store=GcsSink(store),
            mode=mode,
            session_types={"Race"},
            now=NOW,
        )


def test_loaded_sessions_are_the_ones_with_a_marker() -> None:
    store = FakeObjectStore()
    sink = GcsSink(store)
    assert sink.loaded_session_keys({2024}) == set()
    do_run(store)
    assert sink.loaded_session_keys({2024}) == {KEY}
    assert sink.loaded_session_keys({2023}) == set()


def test_data_without_a_marker_does_not_count_as_loaded() -> None:
    store = FakeObjectStore()
    for endpoint in ENDPOINTS:
        store.put(PREFIX % endpoint, b"{}\n", "application/x-ndjson")
    assert GcsSink(store).loaded_session_keys({2024}) == set()


def test_markers_are_found_with_one_listing_per_season() -> None:
    store = FakeObjectStore()
    do_run(store)
    listings: list[str] = []
    original = store.list_names
    store.list_names = lambda prefix: listings.append(prefix) or original(prefix)  # type: ignore[method-assign]
    GcsSink(store).loaded_session_keys({2024})
    assert listings == ["markers/source=openf1/season=2024/"]


def test_incremental_rerun_skips_a_session_with_a_marker_without_any_request() -> None:
    store = FakeObjectStore()
    do_run(store)
    api = FakeOpenF1()
    result = do_run(store, api)
    assert result.loaded == [] and result.already_loaded == [KEY]
    assert api.requests == []


def test_incremental_loads_only_the_session_without_marker() -> None:
    store = FakeObjectStore()
    do_run(store)
    first_marker = store.objects[marker_name(2024, KEY)]
    result = do_run(store, sessions=[RACE, SECOND])
    assert result.loaded == [1] and result.already_loaded == [KEY]
    assert store.objects[marker_name(2024, KEY)] == first_marker  # untouched
    assert marker_name(2024, 1) in store.objects


def test_session_without_marker_is_loaded_again_and_overwritten() -> None:
    store = FakeObjectStore()
    do_run(store)
    del store.objects[marker_name(2024, KEY)]  # as after a run killed before the marker
    store.objects[PREFIX % "laps"] = b"stale\n"
    result = do_run(store)
    assert result.loaded == [KEY]
    assert len(store.objects[PREFIX % "laps"].splitlines()) == EXPECTED_COUNTS["laps"]
    assert marker_name(2024, KEY) in store.objects


def test_failed_session_has_no_marker_and_the_next_run_completes_it() -> None:
    store = FakeObjectStore()
    result = do_run(store, FakeOpenF1({"stints": [httpx.Response(503)] * 3}))
    assert list(result.failed) == [KEY]
    assert marker_name(2024, KEY) not in store.objects
    assert do_run(store).loaded == [KEY]


def test_full_mode_rewrites_a_session_with_a_marker() -> None:
    store = FakeObjectStore()
    do_run(store)
    store.puts.clear()
    result = do_run(store, mode="full")
    assert result.loaded == [KEY]
    assert store.puts == [PREFIX % e for e in ENDPOINTS] + [marker_name(2024, KEY)]
    assert {e: len(store.objects[PREFIX % e].splitlines()) for e in ENDPOINTS} == EXPECTED_COUNTS


def test_unfinished_session_is_neither_requested_nor_written() -> None:
    store = FakeObjectStore()
    live = RACE | {"date_end": "2999-01-01T00:00:00+00:00"}
    api = FakeOpenF1()
    result = do_run(store, api, sessions=[live])
    assert KEY in result.not_ready
    assert api.requests == [] and store.objects == {}
