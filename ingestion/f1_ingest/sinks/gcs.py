"""GCS sink: one NDJSON object per session and endpoint, then a marker that commits the session."""

from __future__ import annotations

import json
import logging
from collections.abc import Collection, Sequence
from datetime import UTC, datetime
from typing import Any, Protocol

from f1_ingest.openf1 import ENDPOINTS, OpenF1Client, Record

logger = logging.getLogger(__name__)

SOURCE = "openf1"
NDJSON = "application/x-ndjson"

# Explicit because the library does not retry an upload without a precondition by default.
# Retrying is safe here: every write replaces the whole object under the same name.
REQUEST_TIMEOUT_SECONDS = 60
RETRY_DEADLINE_SECONDS = 120


class ObjectStore(Protocol):
    """The two bucket operations the sink needs; tests replace it with an in-memory dict."""

    def put(self, name: str, data: bytes, content_type: str) -> None:
        """Create or replace an object; it becomes visible only when complete."""

    def list_names(self, prefix: str) -> list[str]:
        """Names of all objects below the prefix."""


class GcsObjectStore:
    """The real bucket. The only place that imports the Google client."""

    def __init__(self, bucket_name: str, project: str | None = None) -> None:
        # Imported here so that the local target and the tests do not load the client library.
        from google.cloud import storage
        from google.cloud.storage.retry import DEFAULT_RETRY

        # Credentials come from GOOGLE_APPLICATION_CREDENTIALS (a key file outside the repo).
        self._client = storage.Client(project=project)
        self._bucket = self._client.bucket(bucket_name)
        self._retry = DEFAULT_RETRY.with_deadline(RETRY_DEADLINE_SECONDS)

    def put(self, name: str, data: bytes, content_type: str) -> None:
        self._bucket.blob(name).upload_from_string(
            data, content_type=content_type, timeout=REQUEST_TIMEOUT_SECONDS, retry=self._retry
        )

    def list_names(self, prefix: str) -> list[str]:
        blobs = self._client.list_blobs(
            self._bucket, prefix=prefix, timeout=REQUEST_TIMEOUT_SECONDS, retry=self._retry
        )
        return [blob.name for blob in blobs]


def data_name(endpoint: str, season: int, session_key: int) -> str:
    """Hive-style path: BigQuery reads season and session_key from it as partition columns."""
    return (
        f"raw/source={SOURCE}/endpoint={endpoint}/season={season}/"
        f"session_key={session_key}/data.json"
    )


def marker_name(season: int, session_key: int) -> str:
    # Outside raw/: an external table over raw/source=.../endpoint=... can never read it as data.
    return f"{markers_prefix(season)}session_key={session_key}.json"


def markers_prefix(season: int) -> str:
    return f"markers/source={SOURCE}/season={season}/"


def ndjson(records: Sequence[Record]) -> bytes:
    """One record per line, as the API sent it. No records gives an empty object on purpose,
    so that a rerun replaces the lines of an earlier attempt instead of leaving them."""
    # ensure_ascii=False keeps names like "Pérez" readable; json escapes newlines inside strings.
    return b"".join(json.dumps(r, ensure_ascii=False).encode("utf-8") + b"\n" for r in records)


class GcsSink:
    def __init__(self, store: ObjectStore) -> None:
        self._store = store

    def begin_run(self, run_id: str) -> None:
        # Nothing to clean up: a killed run leaves objects without a marker, which the next
        # run overwrites. No `running` state exists in the bucket.
        pass

    def loaded_session_keys(self, seasons: Collection[int]) -> set[int]:
        """Sessions that have a marker: one prefix listing per season, not one request per session.

        The marker is written after all five endpoints, so a marker means the session is complete.
        """
        keys: set[int] = set()
        for season in seasons:
            for name in self._store.list_names(markers_prefix(season)):
                stem = name.rsplit("/", 1)[-1].removesuffix(".json")
                key = stem.removeprefix("session_key=")
                if key.isdigit():
                    keys.add(int(key))
                else:
                    logger.warning("ignoring unexpected object %s below the marker prefix", name)
        return keys

    def load_session(self, session: Record, client: OpenF1Client, run_id: str) -> None:
        """Write the five endpoints, then the marker; raises on the first failing endpoint.

        Each object is written whole or not at all. The marker comes last and is the commit
        point: data without a marker means "not loaded", the cloud form of "success row and
        data in one transaction" (decisions M4). Records go straight from the API response to
        the bucket; nothing is written to local disk.
        """
        session_key = session["session_key"]
        season = session["year"]
        counts: dict[str, int] = {}
        for endpoint in ENDPOINTS:
            records = [session] if endpoint == "sessions" else client.fetch(endpoint, session_key)
            self._store.put(data_name(endpoint, season, session_key), ndjson(records), NDJSON)
            counts[endpoint] = len(records)
            logger.info("gcs %s session_key=%s: %d records", endpoint, session_key, len(records))
        marker: dict[str, Any] = {
            "session_key": session_key,
            "season": season,
            "run_id": run_id,
            "written_at": datetime.now(UTC).isoformat(),
            "counts": counts,
        }
        self._store.put(marker_name(season, session_key), ndjson([marker]), "application/json")
