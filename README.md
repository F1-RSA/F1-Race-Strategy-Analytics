![F1 Race Strategy Analytics - DENG HS26 · End-to-End Batch Data Pipeline](img/F1-RSA%20Banner%20thin.png)
  
**Team:** 06  
**Members:** Florentin Genge · Raphael Wunderlin  
**Module:** Data Engineering (DENG) · Hochschule Luzern · HS26

---

## Use case and target user

**User:** Race strategy analyst (or F1 fantasy league participant) who wants to compare tyre strategies and pit stop timing across drivers and circuits.

**Problem:** Raw F1 timing data is scattered across multiple APIs and hard to query in aggregate. There is no curated dataset that links lap-level pace, tyre compound, stint length, and pit stop timing in a single queryable table.

**Data product:** Curated BigQuery tables enabling queries such as:
- Which tyre compound produces the least degradation per circuit?
- Which team executed the most successful undercuts per season? (planned, not built: see [Known limitations](#known-limitations-and-risks))
- How does lap pace evolve across a stint by compound?

---

## Data sources

| Source | What it provides | Format | Update cadence |
|--------|-----------------|--------|----------------|
| [OpenF1 API](https://openf1.org) | Lap times, stints, pit stops, car telemetry, race control messages, weather | JSON (REST) | After each race weekend |
| [Jolpica-F1 API](https://api.jolpi.ca) | Race results, driver/constructor standings, race schedule | JSON (REST) | After each race weekend |

**Historical coverage:** OpenF1 from 2023; Jolpica from 1950 (results) / 2023 (full detail).  
**Volume estimate:** ~50–200 MB per full season (laps + stints + pit stops), excluding high-frequency telemetry.  
**Known risks:**
- Both APIs are unofficial, community-maintained projects — availability is not guaranteed.
- Schemas may change without notice.
- Rate limits: OpenF1 neither documents a limit nor sends rate-limit headers (checked 2026-10-19), so the client throttles itself to 24 req/min (configurable). Jolpica documents 4 req/s and 500 req/h and announces lower limits, so the client uses 6 req/min (configurable).
- Lap time data may be missing for DNFs, Safety Car periods, or red-flagged sessions.

---

## Architecture v1.0 (final)

![Architecture v1.0](docs/f1_pipeline_arch_v10.svg)

[`docs/f1_pipeline_arch_v10.svg`](docs/f1_pipeline_arch_v10.svg) shows the pipeline as it runs at the final submission. Everything in it is implemented and was run (see the verification in [docs/decisions.md](docs/decisions.md), F6 and F7). There are two paths that share the ingestion image and Kestra:

- **Local path (midterm):** OpenF1 and Jolpica into PostgreSQL (`raw`, `core`, `meta`), flow `f1_weekly_ingestion`, Monday 06:00 UTC.
- **Cloud path (final):** OpenF1 into the GCS raw zone, read by external tables in `f1_raw`, built by dbt into typed views in `f1_staging` and the marts in `f1_marts`, flow `f1_cloud_pipeline`, Monday 07:00 UTC. All cloud resources are created by Terraform; the pipeline runs as the service account `f1-pipeline` with a key file that is mounted read-only into each task container.

The earlier versions stay in `docs/`: [v0.1](docs/f1_pipeline_arch_v01.svg) (pitch) and [v0.2](docs/f1_pipeline_arch_v02.svg) (midterm).

### Changes since v0.2

Every row comes from an entry in [docs/decisions.md](docs/decisions.md).

| Change | Why | Decided in |
|--------|-----|------------|
| Terraform creates the APIs, the bucket `<project>-f1-raw`, the datasets `f1_raw`, `f1_staging`, `f1_marts`, the external tables and the service account `f1-pipeline` (objects of the bucket, data editor on the three datasets, only `bigquery.jobUser` at project level) | Reproducible, removable with `terraform destroy`, least privilege | F1, F3 |
| `--target cloud` writes one NDJSON object per session and endpoint under Hive paths (`season=`, `session_key=`) and a marker object last; the marker is the watermark | No PostgreSQL in the cloud path; a session without a marker is loaded again, so a killed run is repaired by the next one | F2 |
| The raw layer in BigQuery is five external tables with explicit schemas and Hive partitions, not native tables | New data is queryable without a load step; a filter on `season`/`session_key` reads only the matching objects | F3 |
| "BigQuery + dbt" became a dbt project with five staging views and seven marts (three dimensions, three facts, `mart_stint_degradation`) | Typed, tested tables for the use case; `fct_laps` keeps the overlap rule of M6 and adds a rule for in-laps | F4 |
| `fct_laps` is partitioned by `season` and clustered by `session_key`, `driver_number`; 68 dbt data tests, error for wrong results, warn for known source gaps | The table grows by season; a failing test stops the dependent models | F5 |
| A second Kestra flow `f1_cloud_pipeline` runs the cloud ingestion and then `dbt build` in the new image `f1-dbt:local` | One scheduled, retried run from the API to the marts; dbt runs only after a successful load | F6 |
| Jolpica stays on the local path; there is no mapping between OpenF1 and Jolpica ids | The use case (tyre degradation) needs OpenF1 only; documented as a limitation | F4 |

### Changes from v0.1 to v0.2

Every row comes from an entry in [docs/decisions.md](docs/decisions.md).

| Change | Why | Decided in |
|--------|-----|------------|
| "Python batch scripts" became the package `f1_ingest` with one CLI (`--source`, `--season` / `--session-key`, `--mode`, `--meeting-limit`, `--target`) and one shared HTTP layer (token bucket, retry with backoff and jitter, `Retry-After`) | One place for rate limits and retries, testable without network | M2, M4 |
| OpenF1 is throttled to 24 requests per minute, not the 30 of the plan | OpenF1 documents no limit and sends no rate-limit headers, so the client stays conservative; configurable | M2 |
| PostgreSQL got the schemas `raw`, `core` and `meta`; raw tables keep the unchanged JSON (`payload`) next to the natural key | An API change must not break the load; upserts on the key make reruns safe | M3 |
| Incremental loading is "sessions OpenF1 lists minus sessions with five successful endpoint rows in `meta.load_log`"; only finished sessions are loaded; default session types are Race and Sprint | A session counts as loaded only when complete; saves backfill time | M4 |
| The Jolpica client loads one season per run with pagination (100 rows per page, border inside a race) into `raw.jolpica_races` and `raw.jolpica_results` | About 6 requests per season instead of 24 or more; no lost or duplicated rows at page borders | M5 |
| "laps + stints → compound" became the view `core.laps_enriched`: each lap gets the earliest stint that covers it; grain and coverage checks run after every load | A plain join returns pit-stop laps twice; a view is always consistent and needs nothing to schedule | M6 |
| Kestra is concrete: flow `f1_weekly_ingestion` (OpenF1, Jolpica, transform), loaded from `flows/` at startup, Monday 06:00 UTC, retries, one run at a time, inputs for backfill | Visible runs, retries and a queue instead of cron; backfill is a manual run with a season | M7 |
| Kestra has its own metadata database (`kestra_db`) and starts one-shot containers from `f1-ingestion:local` on the compose network `f1_network` through the Docker socket | Orchestration state is separate from the data; the containers must reach `db` by name | M1, M7 |
| `--target cloud` was only a placeholder | The cloud sink belongs to the final milestone; it is implemented in F2, see [Cloud ingestion](#cloud-ingestion) | M4, F2 |
| GitHub Actions workflow runs ruff, the offline tests and the integration tests against a PostgreSQL service | Every push is checked the same way as on a laptop | M8 |

Unchanged from v0.1 to v0.2: Cloud Storage as the data lake, BigQuery with dbt for the curated tables, Terraform and the analytics layer. They were built for the final milestone (see "Changes since v0.2" above).

---

## Data model

The marts in BigQuery (`f1_marts`), built by dbt from the OpenF1 data. All columns are described in [`transformation/dbt/models/marts/schema.yml`](transformation/dbt/models/marts/schema.yml); how to build them is in [Transformation with dbt](#transformation-with-dbt).

| Table | Kind | One row represents | Key | Supports |
|-------|------|--------------------|-----|----------|
| `fct_laps` | fact | One lap of one driver in one session, with compound and tyre age ¹ | `session_key`, `driver_number`, `lap_number` | Pace by compound and tyre age, lap time evolution across a stint |
| `fct_stints` | fact | One tyre stint of a driver, as OpenF1 defines it | `session_key`, `driver_number`, `stint_number` | Stint lengths and compound choices per driver and race |
| `fct_pit_stops` | fact | One pit lane entry (not always a tyre change), with the compound before and after ² | `session_key`, `driver_number`, `pit_entry_at` | Pit timing, pit lane time, compound change per stop |
| `dim_drivers` | dimension | One driver in one session (car numbers are reused, teams change) | `session_key`, `driver_number` | Driver names, acronyms and teams for grouping and labels |
| `dim_circuits` | dimension | One circuit | `circuit_key` | Comparison by circuit ("least degradation per circuit") |
| `dim_sessions` | dimension | One session (Race or Sprint) | `session_key` | Filter by season, race weekend and session type |
| `mart_stint_degradation` | use case | One stint with at least 12 usable laps: lap time slope over tyre age | `session_key`, `driver_number`, `stint_number` | Ready answer to the main question: degradation in s per lap by stint, compound, driver |

> ¹ `compound` and `tyre_age_laps` are not present in the OpenF1 `/laps` endpoint. They are derived from `/stints` by lap range; if two stints cover a lap, the earlier one wins, and a lap with a pit entry takes the stint of the previous lap (see [decisions.md](docs/decisions.md), F4).
>
> ² `compound_in` and `compound_out` are also not present in the OpenF1 `/pit` endpoint. They are derived from the stints before and after each entry.
>
> Sample raw API responses for both sources are available in [`docs/sample_data/`](docs/sample_data/).

---

## Ingestion strategy

**Full load (backfill):** One season per run: `--season 2023` (CLI) or the Kestra input `season`. A season is about 30 Race and Sprint sessions and takes a few minutes; loading 2023 to today means one run per season.  
**Incremental load:** After each race weekend, load only the finished sessions that are not yet loaded (`--mode incremental`, the default). "Loaded" means all five endpoints have a `success` row in `meta.load_log`. Idempotency is ensured by upserting on the natural key of each raw table (for laps `(session_key, driver_number, lap_number)`).  
**Failure handling:** A failed session is logged and the other sessions are still tried (exit code 1). Kestra repeats a failed task up to 3 times with backoff and ends the flow `FAILED` if it still fails; the next run loads exactly the sessions that are missing. Partial loads do not corrupt existing data: every endpoint of a session is written in one transaction.

---

## Repository structure

```
F1-Race-Strategy-Analytics/
├── README.md
├── docker-compose.yml          # PostgreSQL, Kestra (with its own database), the ingestion and dbt images on one network
├── .env.example                # All configuration; the defaults work unchanged
├── .gitignore
├── .github/workflows/ci.yml    # ruff, offline tests and integration tests on every push and pull request
├── db/init/                    # Schema scripts (schemas, raw tables, load log), run on first start
├── ingestion/
│   ├── Dockerfile              # Image with the package installed; stays idle for docker compose exec
│   ├── pyproject.toml          # Package, pinned dependencies, ruff and pytest config
│   ├── f1_ingest/
│   │   ├── cli.py              # Command line: source, season / session-key, mode, target (local or cloud)
│   │   ├── config.py           # Settings from environment variables
│   │   ├── http.py             # Token bucket rate limiter, retry with backoff
│   │   ├── jolpica.py          # Jolpica client: season schedule and results, pagination
│   │   ├── jolpica_load.py     # Jolpica load: schedule, completed rounds, one row per result
│   │   ├── openf1.py           # OpenF1 client: session listing, drivers, laps, stints, pit
│   │   ├── pipeline.py         # Session selection (incremental, unfinished), SessionStore (one per target)
│   │   ├── transform.py        # Builds core.laps_enriched, grain and coverage checks
│   │   ├── sql/                # SQL of the transformation (installed with the package)
│   │   ├── state.py            # meta.load_log: attempts and the "loaded" rule
│   │   └── sinks/
│   │       ├── postgres.py     # Upsert into raw.* on the natural keys
│   │       └── gcs.py          # NDJSON objects per session and endpoint, marker, bucket watermark
│   └── tests/                  # Offline tests, plus `integration` tests that need the compose db
├── docs/
│   ├── data_model.md                 # Schemas, keys, the load log and core.laps_enriched
│   ├── queries/                      # Example queries with real results
│   ├── decisions.md                  # Decision log per work package
│   ├── f1_pipeline_arch_v01.svg      # Architecture v0.1 (pitch)
│   ├── f1_pipeline_arch_v02.svg      # Architecture v0.2 (midterm)
│   ├── f1_pipeline_arch_v10.svg      # Architecture v1.0 (final)
│   ├── kestra_run_success.png        # Screenshot of a successful Kestra run
│   └── sample_data/                  # Raw API sample responses (CSV)
├── flows/                      # Kestra flows, loaded automatically at startup
│   ├── f1_weekly_ingestion.yml       # Local pipeline: OpenF1 and Jolpica into PostgreSQL, transform
│   └── f1_cloud_pipeline.yml         # Cloud pipeline: OpenF1 into GCS, then dbt build (F6)
├── terraform/                  # GCS bucket, BigQuery datasets, service account and its roles
│   ├── external_tables.tf            # Raw layer: BigQuery external tables over the bucket (F3)
│   ├── schemas/                      # One BigQuery schema per OpenF1 endpoint
│   └── terraform.tfvars.example      # Copy to terraform.tfvars and set project_id
├── transformation/dbt/         # Cloud transformation (F4, F5): BigQuery staging views, marts and tests
│   ├── Dockerfile                    # Image f1-dbt:local with the project copied in, used by the cloud flow
│   ├── dbt_project.yml, profiles.yml, requirements.txt
│   ├── macros/                       # Dataset names are used without a prefix
│   ├── models/                       # sources.yml, staging/, marts/ (with schema.yml)
│   └── tests/                        # Singular tests and the generic tests of our own (generic/)
├── sql/                        # Empty placeholder (the midterm SQL lives in ingestion/f1_ingest/sql/)
└── img/                        # Logo and banner used in the README
```

---

## Setup and reproduction

### Prerequisites

- Docker with Docker Compose v2 (`docker compose version`), running. Docker Desktop on macOS and Windows, Docker Engine on Linux.
- About 10 GB of free disk space: the Kestra image alone is about 4 GB, the dbt image about 1 GB (see [Troubleshooting](#troubleshooting) if Docker Desktop reports a read-only file system while pulling it).
- Internet access: Docker Hub and the two public APIs (OpenF1, Jolpica).
- Free ports `5432` (PostgreSQL) and `8080` (Kestra UI) on `127.0.0.1`; both can be changed in `.env`.
- Python 3.11+ only to run the lint and tests on the host (if `python3 --version` is older, use `python3.11`).
- Terraform and a Google Cloud project are needed only for the cloud part ([Cloud infrastructure](#cloud-infrastructure-terraform)), not for the local path.

The commands were run on macOS with Docker Desktop. The quick path, the cloud ingestion and the cloud flow were also run from a fresh clone on Windows 11 with Docker Desktop and Git Bash; two Windows-specific steps are in [Troubleshooting](#windows-the-key-path-in-gcp_key_file--reproduced). Linux is described there but not tested by us.

### Quick path: one race weekend in about 10 minutes

The first start pulls the Kestra image (about 4 GB); with a warm image cache the whole path takes under 2 minutes. If you only need the database and the CLI, `docker compose up -d --build db ingestion` skips that pull.

```bash
# 1. Clone the repository
git clone https://github.com/F1-RSA/F1-Race-Strategy-Analytics.git
cd F1-Race-Strategy-Analytics

# 2. Create the environment file (the defaults work for local development)
cp .env.example .env

# 3. Build and start all services
docker compose up -d --build

# 4. Check that everything is up
docker compose ps
```

Expected: `f1_postgres` and `f1_kestra_postgres` show `healthy`; `f1_kestra`, `f1_ingestion` and `f1_dbt` show `Up` (`f1_dbt` is only used by the cloud flow and needs no configuration to start) (Kestra has no health check; its UI needs another 30 to 60 seconds, see the Kestra path below).

```bash
# 5. Check the connection from inside the network and the schema created by db/init/
docker compose exec ingestion python -c "import socket; socket.create_connection(('db', 5432), 3); print('db reachable')"
docker compose exec db psql -U f1 -d f1_db -c "SELECT 1;" -c "\dt raw.*" -c "\dt meta.*"
```

Expected: `db reachable`, one row with `1`, and the tables `raw.drivers`, `raw.jolpica_races`, `raw.jolpica_results`, `raw.laps`, `raw.meetings`, `raw.pit`, `raw.sessions`, `raw.stints` and `meta.load_log`.

```bash
# 6. Load the first finished race weekend of 2024 (Bahrain, session_key 9472) and run the transform
docker compose exec ingestion python -m f1_ingest.cli --season 2024 --meeting-limit 1 --transform
```

Expected (about 10 seconds, exit code 0; the timestamps and the run id differ):

```
... f1_ingest.pipeline: session 9472 loaded
... f1_ingest: run <id> finished: 1 loaded, 0 already loaded, 0 not ready, 0 failed
... f1_ingest.transform: core.laps_enriched created or replaced
... f1_ingest.transform: grain check passed: 1129 laps, no duplicate key
... f1_ingest.transform: coverage session 9472: 1129 laps, 0 without stint (0.00 %), 0 without known compound, 0 without tyre age, 0 without lap time
... f1_ingest.transform: coverage total: 1129 laps, 0 without stint (0.00 %), 0 without known compound, 0 without tyre age, 0 without lap time
```

```bash
# 7. Verify in PostgreSQL
docker compose exec db psql -U f1 -d f1_db -c "SELECT 'sessions' AS tbl, count(*) FROM raw.sessions UNION ALL SELECT 'drivers', count(*) FROM raw.drivers UNION ALL SELECT 'laps', count(*) FROM raw.laps UNION ALL SELECT 'stints', count(*) FROM raw.stints UNION ALL SELECT 'pit', count(*) FROM raw.pit;"
docker compose exec db psql -U f1 -d f1_db -c "SELECT (SELECT count(*) FROM core.laps_enriched) AS laps_enriched, (SELECT count(*) FROM raw.laps) AS raw_laps;"
docker compose exec db psql -U f1 -d f1_db -c "SELECT count(*) AS laps, count(compound) AS with_compound, sum(tyre_age_laps) AS tyre_age_sum FROM core.laps_enriched;"
docker compose exec db psql -U f1 -d f1_db -c "SELECT session_key, endpoint, status, count(*) AS attempts, max(row_count) AS row_count FROM meta.load_log WHERE source = 'openf1' GROUP BY session_key, endpoint, status ORDER BY session_key, min(log_id);"
```

Expected:

| tbl | count |
|-----|-------|
| sessions | 1 |
| drivers | 20 |
| laps | 1129 |
| stints | 63 |
| pit | 43 |

then `laps_enriched` 1129 and `raw_laps` 1129; `laps` 1129, `with_compound` 1129, `tyre_age_sum` 10943; and five `success` rows for session `9472` (`sessions` 1, `drivers` 20, `laps` 1129, `stints` 63, `pit` 43 rows, one attempt each). The counts can change if OpenF1 corrects its data.

```bash
# 8. Rerun: nothing is loaded again and no count changes
docker compose exec ingestion python -m f1_ingest.cli --season 2024 --meeting-limit 1 --transform
```

Expected (about 1 second): `0 loaded, 1 already loaded, 0 not ready, 0 failed` and the same `grain check passed: 1129 laps`. Repeat step 7: the numbers are identical.

Optional, the race results from Jolpica (40 seconds to 3.5 minutes because of the rate limit): `docker compose exec ingestion python -m f1_ingest.cli --source jolpica --season 2024`, expected `24 rounds loaded` and, in `raw.jolpica_results`, 479 rows. Details and queries are in [Load Jolpica race results](#load-jolpica-race-results).

To stop the services, run `docker compose down`. To also delete the data (fresh start), run `docker compose down -v`.

The next sections are the reference for every option and the checks behind the numbers above. The Kestra path (UI, manual run, rerun, backfill) is in [Orchestration](#orchestration).

### Load data with the ingestion CLI

The commands run inside the ingestion container, which has the package installed. They read the live OpenF1 API (**needs network**) and write to the `raw.*` tables and `meta.load_log`. The client allows 24 requests per minute, so one race takes about 8 seconds.

```bash
# Load the first finished race weekend of 2024 (Bahrain Grand Prix, session_key 9472)
docker compose exec ingestion python -m f1_ingest.cli --season 2024 --meeting-limit 1
```

Expected: the log ends with `1 loaded, 0 already loaded, 0 not ready, 0 failed` and the command exits with code 0.

| Option | Meaning |
|--------|---------|
| `--season YEAR` or `--session-key KEY` | One of them is required. A season loads its finished sessions; a key loads that one session (it must be finished) |
| `--source openf1` (default) / `jolpica` | `jolpica` loads races and results of `--season`, see [below](#load-jolpica-race-results); it takes no `--session-key`, `--session-type` or `--meeting-limit` |
| `--mode incremental` (default) | Skip sessions that are already loaded |
| `--mode full` | Reload every selected session (safe, the writes are upserts) |
| `--meeting-limit N` | With `--season`: only the first N finished race weekends of the season. The same command twice changes nothing; a larger N adds the new weekends |
| `--session-type TYPE` | With `--season`, repeatable. Default `Race`, which in OpenF1 includes the Sprint |
| `--transform` | After loading OpenF1 data, build `core.laps_enriched` and run its checks, see [below](#transform-lap-stint-join-and-checks) |
| `--target local` (default) / `cloud` | `cloud` writes NDJSON objects to the GCS bucket and needs no database, see [Cloud ingestion](#cloud-ingestion). Not combinable with `--transform` (dbt transforms in the cloud) or `--source jolpica` |

`python -m f1_ingest.cli --help` lists the same options. Exit code: `0` all sessions ok, `1` at least one session failed (the others are still tried), `2` invalid use, bad configuration (for the cloud: missing `GCS_BUCKET_NAME`, missing or rejected credentials) or database not reachable.

Verify the result in PostgreSQL:

```bash
# Rows per table
docker compose exec db psql -U f1 -d f1_db -c "SELECT 'sessions' AS tbl, count(*) FROM raw.sessions UNION ALL SELECT 'drivers', count(*) FROM raw.drivers UNION ALL SELECT 'laps', count(*) FROM raw.laps UNION ALL SELECT 'stints', count(*) FROM raw.stints UNION ALL SELECT 'pit', count(*) FROM raw.pit;"

# Duplicate keys (the primary keys make them impossible; 0 shows the upserts did not need a second row)
docker compose exec db psql -U f1 -d f1_db -c "SELECT 'laps' AS tbl, count(*) AS duplicate_keys FROM (SELECT 1 FROM raw.laps GROUP BY session_key, driver_number, lap_number HAVING count(*) > 1) d UNION ALL SELECT 'pit', count(*) FROM (SELECT 1 FROM raw.pit GROUP BY session_key, driver_number, date HAVING count(*) > 1) d;"

# Load log: attempts per session and endpoint
docker compose exec db psql -U f1 -d f1_db -c "SELECT session_key, endpoint, status, count(*) AS attempts, max(row_count) AS row_count FROM meta.load_log WHERE source = 'openf1' GROUP BY session_key, endpoint, status ORDER BY session_key, min(log_id);"

# Sessions that count as loaded (all five endpoints succeeded)
docker compose exec db psql -U f1 -d f1_db -c "SELECT session_key FROM meta.load_log WHERE source = 'openf1' AND status = 'success' GROUP BY session_key HAVING count(DISTINCT endpoint) = 5;"
```

Expected after the first command (counts can change if OpenF1 corrects its data):

| tbl | count |
|-----|-------|
| sessions | 1 |
| drivers | 20 |
| laps | 1129 |
| stints | 63 |
| pit | 43 |

`duplicate_keys` is `0` for `laps` and `pit`. The load log has five `success` rows for `9472` (`sessions` 1, `drivers` 20, `laps` 1129, `stints` 63, `pit` 43 rows) and the last query returns `9472`.

**Rerun is safe.** Repeat the first command: it logs `0 loaded, 1 already loaded` and nothing changes. Force a reload and check the queries again:

```bash
docker compose exec ingestion python -m f1_ingest.cli --season 2024 --meeting-limit 1 --mode full
```

Expected: `1 loaded`, the same row counts as above, still no duplicate keys, and the load log shows `attempts` 2 for every endpoint of `9472`. Only `_run_id` and `_ingested_at` of the rows change.

**Load only what is new.** Raise the limit to add the second weekend (Saudi Arabian Grand Prix, `9480`):

```bash
docker compose exec ingestion python -m f1_ingest.cli --season 2024 --meeting-limit 2
```

Expected: `1 loaded, 1 already loaded`; rows per table: sessions 2, drivers 40, laps 2031, stints 102, pit 62.

**Abort and resume.** Kill a run in the middle of a session (6 seconds after the start), look at the log, then run the same command again:

```bash
docker compose exec ingestion timeout -s KILL 6 python -m f1_ingest.cli --season 2024 --meeting-limit 3
docker compose exec db psql -U f1 -d f1_db -c "SELECT endpoint, status, row_count FROM meta.load_log WHERE session_key = 9488 ORDER BY log_id;"
docker compose exec ingestion python -m f1_ingest.cli --season 2024 --meeting-limit 3
```

Expected after the kill: the first command prints its progress log and ends with exit code `137` (killed); the endpoints that finished are `success`, the one being loaded is still `running`, later ones are missing (in our run `pit` was `running`). The session `9488` is therefore not loaded. The second run logs `marked 1 unfinished log rows of earlier runs as failed`, reloads `9488` and ends with `1 loaded, 2 already loaded`. Final rows per table: sessions 3, drivers 59, laps 3029, stints 157, pit 98. The log keeps both attempts (`failed` and `success` for `pit`).

Other uses: `--season 2024` loads all 30 Race and Sprint sessions of the season (about 8 seconds each); `--session-key 9472 --mode full` reloads one session. Session keys can be found with `https://api.openf1.org/v1/sessions?year=2024&session_type=Race`. To start from an empty database, run `docker compose down -v` and start again.

### Load Jolpica race results

Jolpica (an Ergast-compatible API) delivers the official race results: finishing position, points, grid, status and fastest lap per driver and race. `--source jolpica` loads one season into `raw.jolpica_races` (the schedule) and `raw.jolpica_results` (one row per driver and race). It needs the Jolpica tables, so a database that was created before M5 must be recreated first (**this deletes its data**): `docker compose down -v && docker compose up -d --build`. The client sends about 6 requests per season (one for the schedule, the results in pages of 100 rows) at no more than 6 per minute, so a season takes under a minute.

```bash
# Load 2024: 24 races, results of every completed round
docker compose exec ingestion python -m f1_ingest.cli --source jolpica --season 2024
```

Expected: the log ends with `season 2024, 24 races in schedule, 24 rounds loaded, 0 already loaded, 0 without results yet, 0 not started, 0 failed` and the command exits with code 0. Only rounds whose race has started are loaded: in a running season the later rounds appear as `not started`, and a round that is over but has no published results yet as `without results yet` (a later run loads it).

```bash
# Races and results loaded (the API reports 479 result rows for 2024 in MRData.total)
docker compose exec db psql -U f1 -d f1_db -c "SELECT (SELECT count(*) FROM raw.jolpica_races) AS races, (SELECT count(*) FROM raw.jolpica_results) AS results;"

# Rounds that do not have 20 results (the grid has 20 cars; in 2024 round 3 has 19)
docker compose exec db psql -U f1 -d f1_db -c "SELECT round, count(*) AS results FROM raw.jolpica_results GROUP BY round HAVING count(*) <> 20 ORDER BY round;"

# Duplicate keys and duplicate positions within a race (0 and 0)
docker compose exec db psql -U f1 -d f1_db -c "SELECT count(*) - count(DISTINCT (season, round, driver_id)) AS duplicate_keys, count(*) - count(DISTINCT (round, payload#>>'{Results,0,position}')) AS duplicate_positions FROM raw.jolpica_results;"

# Plausibility: race winners of the first four rounds, and the championship top 3
docker compose exec db psql -U f1 -d f1_db -c "SELECT round, payload->>'raceName' AS race, payload#>>'{Results,0,Driver,code}' AS winner FROM raw.jolpica_results WHERE payload#>>'{Results,0,position}' = '1' ORDER BY round LIMIT 4;"
docker compose exec db psql -U f1 -d f1_db -c "SELECT payload#>>'{Results,0,Driver,code}' AS driver, sum((payload#>>'{Results,0,points}')::numeric) AS points FROM raw.jolpica_results GROUP BY 1 ORDER BY 2 DESC LIMIT 3;"
```

Expected: `races` 24 and `results` 479; round 3 with 19 results is the only row of the second query; `duplicate_keys` 0 and `duplicate_positions` 0; winners VER, VER, SAI, VER (Bahrain, Saudi Arabia, Australia, Japan); top 3 VER 399, NOR 344, LEC 327. The points are lower than the official championship (Verstappen 437) because the sprint races are a separate Jolpica endpoint that is not loaded.

**Rerun is safe.** The second command loads nothing (and makes only the schedule request); `--mode full` rewrites every completed round, and the counts above stay as they are:

```bash
docker compose exec ingestion python -m f1_ingest.cli --source jolpica --season 2024
docker compose exec ingestion python -m f1_ingest.cli --source jolpica --season 2024 --mode full
```

Expected: `0 rounds loaded, 24 already loaded` for the first, `24 rounds loaded, 0 already loaded` for the second, and the same row counts and zero duplicates afterwards.

**A running season.** `--season 2026` loads only the rounds that are over (17 of 23 on 2026-10-21, 22 results each) and a repeated run adds nothing until the next race has been published:

```bash
docker compose exec ingestion python -m f1_ingest.cli --source jolpica --season 2026
```

Which unit counts as loaded is recorded in `meta.load_log` (`source = 'jolpica'`): the unit is part of the `endpoint` text, `races:2024`, `results:2024` (the paginated fetch) and `results:2024:7` (round 7, written together with its rows).

### Transform: lap-stint join and checks

OpenF1's `/laps` has no tyre compound; `/stints` has it per lap range. The transformation joins them into the view `core.laps_enriched` (one row per lap, typed columns: lap time, compound, stint, tyre age in laps, pit-out and lap-time flags) and checks the result. Columns and the join rule are in [docs/data_model.md](docs/data_model.md). The view needs no data of its own, so running the transform again is always safe.

```bash
# Load three race weekends of 2024 (Bahrain, Saudi Arabia, Australia) and run the transform
docker compose exec ingestion python -m f1_ingest.cli --season 2024 --meeting-limit 3 --transform

# The transform alone (after any load, repeatable)
docker compose exec ingestion python -m f1_ingest.transform
```

Expected: the log ends with the checks and the command exits with code 0:

```
grain check passed: 3029 laps, no duplicate key
coverage session 9472: 1129 laps, 0 without stint (0.00 %), 0 without known compound, 0 without tyre age, 0 without lap time
coverage session 9480: 902 laps, 2 without stint (0.22 %), 2 without known compound, 2 without tyre age, 2 without lap time
coverage session 9488: 998 laps, 3 without stint (0.30 %), 3 without known compound, 3 without tyre age, 4 without lap time
coverage total: 3029 laps, 5 without stint (0.17 %), 5 without known compound, 5 without tyre age, 6 without lap time
```

- **Grain check:** no lap appears twice and the view has as many rows as `raw.laps`. A failure is logged as an error and the exit code is `1`.
- **Coverage report:** laps without a stint, known compound, tyre age and lap time, per session and in total. It never fails the run; it warns if more than 2 % of the laps of a session have no stint.

Verify in PostgreSQL:

```bash
# Same number of rows as raw.laps (3029 and 3029)
docker compose exec db psql -U f1 -d f1_db -c "SELECT (SELECT count(*) FROM core.laps_enriched) AS laps_enriched, (SELECT count(*) FROM raw.laps) AS raw_laps;"

# Laps that have a stint but no compound or tyre age (0)
docker compose exec db psql -U f1 -d f1_db -c "SELECT count(*) AS laps_with_stint_but_null FROM core.laps_enriched WHERE stint_number IS NOT NULL AND (compound IS NULL OR tyre_age_laps IS NULL);"

# Why the join takes the earliest stint: laps that a plain BETWEEN join returns twice (0, 0 and 36)
docker compose exec db psql -U f1 -d f1_db -c "SELECT l.session_key, count(*) - count(DISTINCT (l.driver_number, l.lap_number)) AS laps_returned_twice FROM raw.laps l JOIN raw.stints s ON s.session_key = l.session_key AND s.driver_number = l.driver_number AND l.lap_number BETWEEN (s.payload->>'lap_start')::int AND (s.payload->>'lap_end')::int GROUP BY 1 ORDER BY 1;"

# One of those laps: driver 27, Australia. Stint 1 ends and stint 2 starts on lap 17; lap 17 stays HARD
docker compose exec db psql -U f1 -d f1_db -c "SELECT lap_number, stint_number, compound, tyre_age_laps, is_pit_out_lap FROM core.laps_enriched WHERE session_key = 9488 AND driver_number = 27 AND lap_number BETWEEN 15 AND 19 ORDER BY lap_number;"
```

Expected: `3029 | 3029`; `0`; `0, 0, 36` for 9472, 9480 and 9488; and for driver 27 laps 15 to 17 `HARD` (stint 1, tyre age 14 to 16), laps 18 and 19 `MEDIUM` (stint 2, tyre age 1 and 2, lap 18 is the pit-out lap).

> **These results may not reproduce on freshly loaded data** (observed on 2026-12-08): OpenF1 now sends no overlapping stints for 2024. For driver 27 in Australia stint 1 ends on lap 16 and stint 2 starts on lap 17, so the checks that involve session 9488 (36 laps returned twice, lap 17 `HARD`, and the tyre age sum below) are expected to differ. The local view was not rerun to confirm this; the dbt model `fct_laps` handles the new shape ([decisions.md](docs/decisions.md), F4).

The example queries for the use case are in [docs/queries/](docs/queries/): average lap time by compound and tyre age, and degradation per stint. Each file has its explanation and the real result. Run one with `docker compose exec -T db psql -U f1 -d f1_db < docs/queries/degradation_per_stint.sql`.

**Rerun is safe.** Run the transform again: the counts, the compounds and the sums stay the same.

```bash
docker compose exec ingestion python -m f1_ingest.transform
docker compose exec db psql -U f1 -d f1_db -c "SELECT count(*) AS laps, count(compound) AS with_compound, sum(tyre_age_laps) AS tyre_age_sum FROM core.laps_enriched;"
```

Expected: `3029 | 3024 | 37878`, as after the first run.

### Ingestion package: lint, tests and OpenF1 smoke run

The ingestion package runs on the host in a virtual environment. Run all commands from the repository root (on Windows, activate with `.venv\Scripts\activate`).

```bash
# 1. Create a virtual environment and install the package with its dev tools (ruff, pytest)
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e "./ingestion[dev]"

# 2. Lint and check formatting
ruff check ingestion
ruff format --check ingestion

# 3. Run the tests (offline: recorded fixtures, network access is blocked)
pytest ingestion
```

Expected: `All checks passed!`, `28 files already formatted` and `137 passed, 71 deselected`.

The 71 deselected tests are the `integration` tests. They need the compose database and run in a throwaway database (`f1_test_<random>`, created and dropped by the tests, with the unchanged scripts from `db/init/`), so the data in `f1_db` is never touched. Start the database, load the settings from `.env` (its `POSTGRES_HOST=db` only resolves inside the compose network, so override it) and select them with the marker:

```bash
docker compose up -d db
set -a; source .env; set +a
POSTGRES_HOST=localhost pytest ingestion -m integration
```

Expected: `71 passed, 137 deselected`. If the database is not reachable the tests are skipped with the reason, never failed. CI runs the same commands against a PostgreSQL service and fails if any of them is skipped.

Smoke run against the live OpenF1 API (**needs network**). It fetches all five endpoints for one finished race (2024 Bahrain Grand Prix, `session_key` 9472) with five requests and takes about 10 seconds because of the rate limiter. Settings come from environment variables; if none are set, the defaults from `.env.example` apply.

```bash
python - <<'EOF'
import logging
from f1_ingest.config import Settings
from f1_ingest.openf1 import OpenF1Client

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
with OpenF1Client.from_settings(Settings.from_env()) as client:
    data = client.fetch_session(9472)
print({endpoint: len(records) for endpoint, records in data.items()})
EOF
```

Expected last line: `{'sessions': 1, 'drivers': 20, 'laps': 1129, 'stints': 63, 'pit': 43}` (counts can change if OpenF1 corrects its data).

The ingestion image contains the package (installed with its pinned direct dependencies), so the CLI runs with `docker compose exec`. After changing the code, rebuild with `docker compose up -d --build`. The image never contains the tests (`ingestion/.dockerignore`); they run on the host and in CI (`.github/workflows/ci.yml`).

### Cloud infrastructure (Terraform)

`terraform/` creates everything the cloud pipeline needs in an existing Google Cloud project. The only required variable is `project_id`; `region` defaults to `europe-west6` (Zurich).

| Resource | Name | Purpose |
|----------|------|---------|
| APIs | BigQuery, Cloud Storage, IAM, Cloud Resource Manager | Enabled if the project does not have them yet; they stay enabled after `destroy` |
| Cloud Storage bucket | `<project_id>-f1-raw` | Raw zone of the data lake (NDJSON per session and endpoint, F2). Uniform access, public access prevented, no versioning, no soft delete |
| BigQuery datasets | `f1_raw`, `f1_staging`, `f1_marts` | External tables over the bucket (F3), dbt staging and marts (F4); same location as the bucket |
| Service account | `f1-pipeline@<project_id>.iam.gserviceaccount.com` | Identity of the pipeline; Terraform creates no key |

**Roles of the service account** (and why not more):

| Role | Scope | Why |
|------|-------|-----|
| `roles/storage.objectAdmin` | the raw bucket only | Write, list, read and overwrite objects (a rerun replaces the same object, which needs delete). No bucket settings, no other buckets |
| `roles/bigquery.dataEditor` | the three datasets only | Create and replace external tables, views and tables. No access to other datasets, cannot create datasets |
| `roles/bigquery.jobUser` | project | Every query is a job, and jobs can only be granted at project level. Gives no access to data by itself |

#### Prerequisites

- A Google Cloud project with a **billing account linked** (Cloud Storage needs billing; the free tier covers the volumes of this project).
- [Terraform](https://developer.hashicorp.com/terraform/install) 1.5 or newer (`terraform version`).
- [Google Cloud CLI](https://cloud.google.com/sdk/docs/install) (`gcloud version`), used only to log in.
- The person running `terraform apply` needs `roles/owner` on the project, or these roles: `roles/serviceusage.serviceUsageAdmin`, `roles/storage.admin`, `roles/bigquery.admin`, `roles/iam.serviceAccountAdmin`, `roles/resourcemanager.projectIamAdmin`.

#### Apply

```bash
# 1. Log in; Terraform uses these application default credentials
gcloud auth application-default login

# 2. Set your project ID (terraform.tfvars is ignored by git)
cd terraform
cp terraform.tfvars.example terraform.tfvars
# edit terraform.tfvars: project_id = "<your-project-id>"

# 3. Create the resources (about 1-2 minutes, 19 resources on an empty project)
terraform init
terraform plan
terraform apply

# 4. Names for the next steps
terraform output
```

Instead of the file, the project ID can be passed directly: `terraform apply -var="project_id=<your-project-id>"`.

#### Verify

```bash
PROJECT_ID=$(terraform output -raw project_id)

# Bucket exists in the region and is not public
gcloud storage buckets describe gs://$(terraform output -raw bucket_name) \
  --format="value(location,iamConfiguration.publicAccessPrevention)"

# The three datasets
bq ls --project_id=$PROJECT_ID

# Roles of the service account at project level (only roles/bigquery.jobUser)
gcloud projects get-iam-policy $PROJECT_ID \
  --flatten="bindings[].members" \
  --filter="bindings.members:$(terraform output -raw service_account_email)" \
  --format="value(bindings.role)"
```

#### Destroy

```bash
cd terraform
terraform destroy
```

`destroy` also deletes the data in the bucket and the datasets (`force_destroy = true`), because the raw zone can be reloaded from the APIs. Set `force_destroy = false` in `terraform.tfvars` to make `destroy` fail while data exists. The enabled APIs stay enabled. The service account ID `f1-pipeline` cannot be reused for a few minutes after it was deleted, so an `apply` right after a `destroy` can fail with "already exists"; waiting and running `apply` again solves it.

#### Credentials for the pipeline

Terraform creates no service account key, because a key in the state file would be stored in plain text. How the pipeline gets them is described in [Cloud ingestion](#cloud-ingestion). Whatever the method, a key file never goes into the repository; `.gitignore` excludes `*-key.json`, `*credentials*.json` and `service-account*.json`, and the state files.

### Cloud ingestion

`--target cloud` loads OpenF1 sessions straight from the API response into the raw-zone bucket (API, memory, GCS): no PostgreSQL, no local file. It is the data lake that the BigQuery external tables (F3) read.

**Prerequisites:** [Terraform applied](#apply) (bucket and service account exist), `gcloud` logged in as a person who may create keys for the service account (Owner, or `roles/iam.serviceAccountKeyAdmin`), Docker for the container variant.

#### Credentials

The pipeline runs as the service account `f1-pipeline` with a key file that lives **outside** the repository. Create it once (the key is shown nowhere and not stored by Terraform):

```bash
mkdir -p ~/.config/f1-rsa && chmod 700 ~/.config/f1-rsa
gcloud iam service-accounts keys create ~/.config/f1-rsa/f1-pipeline-key.json \
  --iam-account "$(terraform -chdir=terraform output -raw service_account_email)"
chmod 600 ~/.config/f1-rsa/f1-pipeline-key.json
```

If key creation is refused, the organisation policy `iam.disableServiceAccountKeyCreation` is probably active; use a project outside that organisation or ask for an exception.

Then set these in `.env` (the file is ignored by git):

```bash
GCP_PROJECT_ID=<your-project-id>
GCS_BUCKET_NAME=<project-id>-f1-raw        # terraform output -raw bucket_name
GCP_KEY_FILE=/home/you/.config/f1-rsa/f1-pipeline-key.json   # absolute host path
```

On Windows use `/run/desktop/mnt/host/c/Users/you/...` instead of `C:/Users/you/...`, see [Troubleshooting](#windows-the-key-path-in-gcp_key_file--reproduced).

How the key reaches the code: the Google client reads `GOOGLE_APPLICATION_CREDENTIALS`. In the container that variable is fixed to `/run/secrets/gcp-key.json` by `docker-compose.yml`, and the key file is mounted read-only for one run (`-v`). `GCP_KEY_FILE` is a host path and is only used for that mount. Nothing is baked into the image, nothing is in a flow file, and the CLI never logs the key.

Why a key file, and what it does not protect: see [decisions.md](docs/decisions.md) (F2). In short, the key works until it is deleted, so keep it out of every repository and chat and delete it when you are done: `gcloud iam service-accounts keys list --iam-account <email>` and `keys delete <KEY_ID>`.

#### Load one race weekend

```bash
set -a; . ./.env; set +a      # GCS_BUCKET_NAME and GCP_KEY_FILE for the commands below
docker compose run --rm --no-deps \
  -v "$GCP_KEY_FILE:/run/secrets/gcp-key.json:ro" \
  ingestion python -m f1_ingest.cli --season 2024 --meeting-limit 1 --target cloud
```

`--no-deps` keeps Docker from starting PostgreSQL: the cloud target does not need it. Without Docker, in a virtual environment with the package installed: `GOOGLE_APPLICATION_CREDENTIALS="$GCP_KEY_FILE" python -m f1_ingest.cli --season 2024 --meeting-limit 1 --target cloud`.

Expected: `1 loaded, 0 already loaded, 0 not ready, 0 failed` and exit code 0, after about 10 seconds (measured: 11 s including the container start). All options of the [CLI table](#load-data-with-the-ingestion-cli) apply except `--transform` and `--source jolpica`.

#### Verify

```bash
# Objects of the weekend: five data objects and the marker
gcloud storage ls -r "gs://$GCS_BUCKET_NAME/**"

# Lines per object = records per endpoint (session 9472: 1, 20, 1129, 63, 43)
for e in sessions drivers laps stints pit; do
  printf '%s ' "$e"
  gcloud storage cat "gs://$GCS_BUCKET_NAME/raw/source=openf1/endpoint=$e/season=2024/session_key=9472/data.json" | wc -l
done

# Every line is valid JSON (expected: 1129 valid lines)
gcloud storage cat "gs://$GCS_BUCKET_NAME/raw/source=openf1/endpoint=laps/season=2024/session_key=9472/data.json" \
  | python3 -c "import sys, json; print(sum(1 for line in sys.stdin if json.loads(line)), 'valid lines')"

# The marker: when, which run, how many records per endpoint
gcloud storage cat "gs://$GCS_BUCKET_NAME/markers/source=openf1/season=2024/session_key=9472.json"
```

Expected: the listing shows five `data.json` objects and one marker; the laps object is about 627 KB with the content type `application/x-ndjson`; the marker reads `{"session_key": 9472, "season": 2024, "run_id": "...", "written_at": "...", "counts": {"sessions": 1, "drivers": 20, "laps": 1129, "stints": 63, "pit": 43}}`.

Repeat the load command: `0 loaded, 1 already loaded`, and no object changes (`gcloud storage ls -l -a -r "gs://$GCS_BUCKET_NAME/**"` shows the same generation numbers). With `--mode full` the objects get new generations and the same counts.

> OpenF1 answers every request with 401 while a Formula 1 session is running (even for past sessions). The CLI then exits with 1 and writes nothing; run the command again after the session.

#### Layout

```
raw/source=openf1/endpoint=<endpoint>/season=<year>/session_key=<key>/data.json   # NDJSON, one API record per line
markers/source=openf1/season=<year>/session_key=<key>.json                        # written last: the session is complete
```

The `raw/` paths are Hive partitions for BigQuery (F3: one external table per endpoint over `raw/source=openf1/endpoint=<endpoint>/`). The markers are outside `raw/`, so a table over `raw/` can never read them as data.

> Hive partition keys and columns inside the files must not overlap, and the OpenF1 records contain `session_key`. The external tables therefore use an explicit schema without that column (see [Raw layer in BigQuery](#raw-layer-in-bigquery)).

#### Incremental, full and after a failure

- **Incremental (default):** the sessions OpenF1 lists, minus the sessions that have a marker. The markers of a season are found with one listing of `markers/source=openf1/season=<year>/`. A second identical command loads nothing and changes no object.
- **`--mode full`:** rewrites every selected session (the same objects, the marker last). Use it to pick up corrections by OpenF1.
- **After a failure or a killed run:** a session without a marker counts as not loaded. Its objects of the failed attempt are overwritten when the next run loads it, so just run the same command again. If the rerun returns fewer records, the objects are replaced, so no stale lines remain.
- One run at a time: two runs that load the same session at once overwrite each other's objects (the result is still complete, but both do the work).

### Raw layer in BigQuery

The dataset `f1_raw` holds one **external table** per OpenF1 endpoint over the raw zone. BigQuery reads the NDJSON objects in the bucket at query time, so a session is queryable as soon as the cloud ingestion has written it. There is no load step, no scheduled job and no copy of the data. Terraform creates the tables together with the rest of the infrastructure ([`terraform/external_tables.tf`](terraform/external_tables.tf), one schema file per table in [`terraform/schemas/`](terraform/schemas/)).

| Table | Reads | Grain |
|-------|-------|-------|
| `f1_raw.openf1_sessions` | `raw/source=openf1/endpoint=sessions/*` | one row per session |
| `f1_raw.openf1_drivers` | `raw/source=openf1/endpoint=drivers/*` | one row per driver and session |
| `f1_raw.openf1_laps` | `raw/source=openf1/endpoint=laps/*` | one row per lap of a driver |
| `f1_raw.openf1_stints` | `raw/source=openf1/endpoint=stints/*` | one row per tyre stint of a driver |
| `f1_raw.openf1_pit` | `raw/source=openf1/endpoint=pit/*` | one row per pit lane entry |

**Columns:** the fields of the API record with the types JSON already has (`INTEGER`, `FLOAT`, `BOOLEAN`, `STRING`), plus the two partition columns `season` and `session_key` (`INTEGER`), which come from the object path. Timestamps (`date_start`, `date_end`, `date`) and `gmt_offset` stay strings as the API sent them and are typed in dbt staging (F4).

**Not in the tables, on purpose** (the table setting `ignore_unknown_values` skips them):

- `session_key` inside the records: it is the same value as the path key, and a column with the name of a partition key is not allowed.
- `segments_sector_1/2/3` of `laps`: arrays with `null` elements (for example `[null, 2048, 2049]`), which a BigQuery array column cannot hold. The pipeline does not use mini-sector data. The objects in the bucket still contain them.
- Fields that OpenF1 adds later. They do not break the tables, but they stay invisible until they are added to the schema file.

**Why external and not native tables:** see [decisions.md](docs/decisions.md) (F3). In short, the bucket is already the single copy of the raw data. An external table makes a new session visible without a load job and without a second state that could drift from the bucket. The data volume (a few MB per season) is too small for native storage to matter.

#### Create

The tables are part of `terraform apply` (see [Apply](#apply)). On a project where F1 is already applied, the same command adds the five tables:

```bash
cd terraform
terraform apply          # plan: 5 to add (the external tables)
terraform output raw_tables
```

#### Verify

Load at least one weekend first ([Load one race weekend](#load-one-race-weekend)). Then, with `gcloud` logged in as a person with access to the project:

```bash
PROJECT_ID=$(terraform -chdir=terraform output -raw project_id)

# The five tables
bq ls --project_id=$PROJECT_ID f1_raw

# Rows per table and session (session 9472: sessions 1, drivers 20, laps 1129, stints 63, pit 43)
bq query --project_id=$PROJECT_ID --use_legacy_sql=false '
SELECT "sessions" AS t, session_key, COUNT(*) AS n FROM f1_raw.openf1_sessions GROUP BY session_key
UNION ALL SELECT "drivers", session_key, COUNT(*) FROM f1_raw.openf1_drivers GROUP BY session_key
UNION ALL SELECT "laps", session_key, COUNT(*) FROM f1_raw.openf1_laps GROUP BY session_key
UNION ALL SELECT "stints", session_key, COUNT(*) FROM f1_raw.openf1_stints GROUP BY session_key
UNION ALL SELECT "pit", session_key, COUNT(*) FROM f1_raw.openf1_pit GROUP BY session_key
ORDER BY session_key, t'

# Partition pruning: a filter on session_key reads only that session's object
bq query --project_id=$PROJECT_ID --use_legacy_sql=false --dry_run \
  'SELECT lap_number, lap_duration FROM f1_raw.openf1_laps WHERE season = 2024 AND session_key = 9472'
```

Expected: one row per endpoint and loaded session with the counts of the [cloud ingestion check](#verify-1). After a further cloud run, the new sessions appear in the same query without another command.

> **Order matters:** BigQuery reads only objects that exist. A query on a table whose prefix is still empty fails or returns no rows, so run the cloud ingestion before the first query.

### Transformation with dbt

dbt reads the external tables in `f1_raw` and builds typed views in `f1_staging` and tables in `f1_marts` ([`transformation/dbt/`](transformation/dbt/), tables and grain in [Data model](#data-model)). Every run rebuilds the marts completely from the raw zone, so a rerun is safe.

**Prerequisites:** [Terraform applied](#apply), at least one weekend [loaded into the bucket](#load-one-race-weekend), the service account key of [Credentials](#credentials), `GCP_PROJECT_ID` set in `.env`, Python 3.11, and `gcloud`/`bq` logged in for the checks. Run everything from the repository root.

```bash
# 1. Once: dbt in its own virtual environment, outside the repository
python3.11 -m venv ~/.venvs/f1-dbt
~/.venvs/f1-dbt/bin/pip install -r transformation/dbt/requirements.txt

# 2. In every new shell. The key path is only exported here, not written to .env
set -a; . ./.env; set +a
export GOOGLE_APPLICATION_CREDENTIALS="$HOME/.config/f1-rsa/f1-pipeline-key.json"
export DBT_PROJECT_DIR=transformation/dbt DBT_PROFILES_DIR=transformation/dbt

# 3. Test the connection, then build everything (about 10 seconds for one season)
~/.venvs/f1-dbt/bin/dbt debug
~/.venvs/f1-dbt/bin/dbt build
```

Expected: `All checks passed!`, then 80 nodes (5 views, 7 tables, 68 data tests): `PASS=75 WARN=5 ERROR=0 SKIP=0` for the season 2024 ⁴.

⁴ Measured on 2026-12-10 three ways with the same result: on the host as above, in the dbt container (`docker compose run`) and in the Kestra flow ([Cloud pipeline](#cloud-pipeline-end-to-end-run-with-kestra)). The warnings are listed in [Data quality tests](#data-quality-tests).

#### Verify

```bash
# Rows and distinct keys per mart (the two numbers of a line must be equal)
bq query --project_id="$GCP_PROJECT_ID" --use_legacy_sql=false '
SELECT "dim_circuits" AS mart, COUNT(*) AS row_count, COUNT(DISTINCT circuit_key) AS distinct_keys FROM f1_marts.dim_circuits
UNION ALL SELECT "dim_drivers", COUNT(*), COUNT(DISTINCT FORMAT("%d-%d", session_key, driver_number)) FROM f1_marts.dim_drivers
UNION ALL SELECT "dim_sessions", COUNT(*), COUNT(DISTINCT session_key) FROM f1_marts.dim_sessions
UNION ALL SELECT "fct_laps", COUNT(*), COUNT(DISTINCT FORMAT("%d-%d-%d", session_key, driver_number, lap_number)) FROM f1_marts.fct_laps
UNION ALL SELECT "fct_pit_stops", COUNT(*), COUNT(DISTINCT FORMAT("%d-%d-%t", session_key, driver_number, pit_entry_at)) FROM f1_marts.fct_pit_stops
UNION ALL SELECT "fct_stints", COUNT(*), COUNT(DISTINCT FORMAT("%d-%d-%d", session_key, driver_number, stint_number)) FROM f1_marts.fct_stints
UNION ALL SELECT "mart_stint_degradation", COUNT(*), COUNT(DISTINCT FORMAT("%d-%d-%d", session_key, driver_number, stint_number)) FROM f1_marts.mart_stint_degradation
ORDER BY mart'

# Use case: the stints with the largest degradation in the Bahrain Grand Prix 2024
bq query --project_id="$GCP_PROJECT_ID" --use_legacy_sql=false '
SELECT d.name_acronym AS driver, m.stint_number, m.compound, m.laps_used, m.slow_laps,
  ROUND(m.degradation_s_per_lap, 3) AS degradation_s_per_lap
FROM f1_marts.mart_stint_degradation AS m
JOIN f1_marts.dim_drivers AS d USING (session_key, driver_number)
WHERE m.session_key = 9472
ORDER BY m.degradation_s_per_lap DESC
LIMIT 3'
```

Expected, as of 2026-12-08 (OpenF1 can change its data):

| Mart | Season 2024 loaded (30 sessions) | Only session 9472 ³ |
|------|---------------------------------:|--------------------:|
| `dim_circuits` | 24 | 1 |
| `dim_drivers` | 599 | 20 |
| `dim_sessions` | 30 | 1 |
| `fct_laps` | 29052 | 1129 |
| `fct_pit_stops` | 865 | 43 |
| `fct_stints` | 1469 | 63 |
| `mart_stint_degradation` | 968 | 48 |

The second query returns `SAR 4 SOFT 14 0 0.176`, `RIC 3 SOFT 20 0 0.123` and `BOT 2 HARD 16 0 0.099`, the same slopes as the midterm query in [docs/queries/](docs/queries/degradation_per_stint.sql).

³ The rows of that session in the full build; a build over only this session was not run.

#### Data quality tests

`dbt build` runs the tests right after each model. A test with severity **error** fails the build and skips the models that depend on it; a **warn** only reports. `dbt test` runs the tests alone.

| What | Where | Severity |
|------|-------|----------|
| Grain: unique and not-null keys, on the staging views and on every mart | `models/staging/schema.yml`, `models/marts/schema.yml` | error |
| Foreign keys: session, circuit, driver in a session, stint of a lap and of a pit stop | `models/marts/schema.yml` | error |
| `compound` is one of SOFT, MEDIUM, HARD, INTERMEDIATE, WET, UNKNOWN | `models/marts/schema.yml` | error |
| Impossible values: lap time under 40 s, negative tyre age or pit duration, lap number outside 1 to 100 | `models/marts/schema.yml` | error |
| More than 1 % of the laps of a season without a stint | `tests/laps_without_stint_share.sql` | error |
| Implausible but known: lap time over 300 s, pit lane over 120 s (red flags) | `models/marts/schema.yml` | warn |
| Known gaps: laps without a stint or without a time, drivers or sessions without laps | `models/marts/schema.yml`, `tests/` | warn |

Expected warnings for 2024 (measured on 2026-12-10). They are known properties of the OpenF1 data, not errors of the pipeline, so they do not fail `dbt build` or the Kestra flow:

| Test | Rows | Why |
|------|-----:|-----|
| `in_range_fct_pit_stops_pit_lane_duration_s__120` | 50 | Pit lane times include the waiting time under red flags (up to 2394 s, F4) |
| `in_range_fct_laps_lap_duration_s__300` | 33 | Very slow laps, probably laps under red flag or suspension (not checked one by one) |
| `not_null_fct_laps_lap_duration_s` | 100 | OpenF1 sends no lap time for these laps, about half of them lap 1 (M6) |
| `not_null_fct_laps_stint_number` | 47 | Laps that no stint covers: stints without a lap range and retirement laps (M6, F4) |
| `drivers_without_laps` | 1 | A driver listed for a session without a lap, probably a non-starter (not checked which) |

#### Partitioning and clustering

`fct_laps` is partitioned by `season` (integer range) and clustered by `session_key`, `driver_number`. To compare the bytes processed with an unpartitioned copy of the same rows (needs `bq` logged in and a built `fct_laps`):

```bash
bash docs/queries/partitioning_bytes.sh
```

Measured on 2026-12-10 (season 2024, `fct_laps` 29052 rows, 2.65 MB; same queries through the BigQuery client of the dbt image, because `bq` was not installed):

| Filter | Bytes processed, unpartitioned copy | Bytes processed, `fct_laps` | Bytes billed (both) |
|--------|------------------------------------:|----------------------------:|--------------------:|
| none | 231616 | 231616 | 10485760 |
| `season = 2024` | 464032 | 464032 | 10485760 |
| `+ session_key = 9472` | 696448 | 695104 | 10485760 |
| `+ driver_number = 1` | 928864 | 927072 | 10485760 |

With one season there is one partition, so the season filter cannot skip anything, and the table is far too small for clustering to skip blocks (about 1.3 KB less). Every query is billed at the minimum of 10 MB. The design pays off only with more seasons and more data ([decisions.md](docs/decisions.md), F5).

> **Read the degradation mart with care.** The slopes are not corrected for fuel load, which makes them too low, and safety car laps can dominate them. Filter on `slow_laps = 0` before comparing stints.

---

## Orchestration

Kestra runs the pipeline with two flows, both in [`flows/`](flows/). The folder is mounted into the Kestra container and loaded at startup (`server standalone --flow-path /app/flows`), so nothing is created by hand in the UI. Kestra keeps its own metadata in a separate Postgres (`kestra_db`); the F1 data stays in `db`.

| Flow | What it does | Schedule |
|------|--------------|----------|
| `f1rsa.f1_weekly_ingestion` | Local pipeline (midterm): OpenF1 and Jolpica into PostgreSQL, then `core.laps_enriched` | Monday 06:00 UTC |
| `f1rsa.f1_cloud_pipeline` | Cloud pipeline (final): OpenF1 into the GCS raw zone, then `dbt build` in BigQuery, see [Cloud pipeline](#cloud-pipeline-end-to-end-run-with-kestra) | Monday 07:00 UTC |

Every run of the local flow starts three one-shot containers from the ingestion image (`f1-ingestion:local`) on the compose network `f1_network`, so the host name `db` resolves:

1. `ingest_openf1`: `python -m f1_ingest.cli --season <season> --mode <mode> [--meeting-limit N]` (or `--session-key`).
2. `ingest_jolpica`: `python -m f1_ingest.cli --source jolpica --season <season>` (skipped if `include_jolpica` is off).
3. `transform`: `python -m f1_ingest.transform` rebuilds `core.laps_enriched` and runs its checks.

| Input | Default | Meaning |
|-------|---------|---------|
| `season` | 2024 | Season to load (ignored if `session_key` is set) |
| `session_key` | empty | Load only this OpenF1 session |
| `mode` | `incremental` | `incremental` skips what is loaded, `full` reloads and overwrites |
| `target` | `local` | Only `local`; the cloud target has its own flow, `f1_cloud_pipeline` |
| `meeting_limit` | empty | Only the first N race weekends (small test runs, backfill) |
| `include_jolpica` | on | Also load the Jolpica race results |

**Schedule:** every Monday 06:00 UTC with the season of that day and `mode=incremental`, so it loads what finished since the last run. **Concurrency:** one run at a time, a second one waits in the queue. **Retries:** each load task is tried up to 3 times with exponential backoff (30 s, then 60 s). If a task still fails, the flow ends `FAILED` and `transform` does not run.

### Kestra path: start, run, rerun, backfill

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```

The first start needs 30 to 60 seconds before the UI answers. Open http://localhost:8080 and log in with the local-development values from `.env` (`KESTRA_USER` / `KESTRA_PASSWORD`, default `admin@kestra.local` / `Kestra_local_dev1`). Under **Flows** the namespace `f1rsa` holds `f1_weekly_ingestion`; Kestra also lists its own `tutorial` example flows, ignore them.

**Manual run:** open the flow, click **Execute**, enter `season` = 2024 and `meeting_limit` = 1, click **Execute**. Expected: the three tasks turn green (first run: OpenF1 about 10 s for one weekend, Jolpica between 40 seconds and 3.5 minutes because of its rate limit). The same run from the command line:

```bash
curl -s -u admin@kestra.local:Kestra_local_dev1 -X POST \
  http://127.0.0.1:8080/api/v1/main/executions/f1rsa/f1_weekly_ingestion \
  -F season=2024 -F meeting_limit=1
```

**Rerun:** execute the flow again with the same inputs. Expected: green, the OpenF1 log says `0 loaded, 1 already loaded`, Jolpica `0 rounds loaded, 24 already loaded`, and the counts below stay the same. `mode` = `full` rewrites the rows instead of skipping them and still leaves the counts unchanged.

**Backfill of a past season:** execute with `season` = 2023, `mode` = `incremental`. Add `meeting_limit` = 1 to try it on one weekend; leave it empty for the whole season (about 30 sessions, a few minutes; Jolpica adds up to 3.5 minutes). Running it again loads only what is missing.

Check the result in the database:

```bash
docker compose exec db psql -U f1 -d f1_db -c "
SELECT 'raw.sessions' AS t, count(*) FROM raw.sessions UNION ALL
SELECT 'raw.laps', count(*) FROM raw.laps UNION ALL
SELECT 'raw.stints', count(*) FROM raw.stints UNION ALL
SELECT 'raw.pit', count(*) FROM raw.pit UNION ALL
SELECT 'raw.jolpica_results', count(*) FROM raw.jolpica_results UNION ALL
SELECT 'core.laps_enriched', count(*) FROM core.laps_enriched;"
docker compose exec db psql -U f1 -d f1_db -c "SELECT source, split_part(endpoint, ':', 1) AS endpoint, status, count(*) FROM meta.load_log GROUP BY 1, 2, 3 ORDER BY 1, 2, 3;"
```

Expected on a fresh database after `season` = 2024 with `meeting_limit` = 1 (and unchanged after a rerun): `raw.sessions` 1, `raw.laps` 1129, `raw.stints` 63, `raw.pit` 43, `raw.jolpica_results` 479, `core.laps_enriched` 1129. A backfill of 2023 with `meeting_limit` = 1 then gives 2 sessions, 2187 laps, 133 stints, 43 pit rows (the 2023 weekend has none in OpenF1), 919 Jolpica results and 2187 rows in `core.laps_enriched`; running it again changes nothing. The load log shows `success` rows only.

![A successful Kestra run](docs/kestra_run_success.png)

**Changing the flow:** edit `flows/f1_weekly_ingestion.yml` and run `docker compose restart kestra`; flows are loaded at startup only. **Docker socket:** Kestra needs `/var/run/docker.sock` to start the ingestion containers, which gives it control of the host's Docker. That is acceptable for a local setup and is the reason the UI is bound to `127.0.0.1`; see `docs/decisions.md` (M7). Log lines from the CLI appear with level ERROR in Kestra because Python logs to stderr; the task state is what counts.

### Cloud pipeline: end-to-end run with Kestra

The flow [`flows/f1_cloud_pipeline.yml`](flows/f1_cloud_pipeline.yml) goes from the API to the marts in two tasks, each a one-shot container:

1. `ingest_cloud` (image `f1-ingestion:local`): `python -m f1_ingest.cli --season <season> --mode <mode> --target cloud` (or `--session-key`, optionally `--meeting-limit`) writes the sessions to the raw zone, as in [Cloud ingestion](#cloud-ingestion).
2. `dbt_build` (image `f1-dbt:local`): `dbt build` builds the staging views and marts and runs the 68 tests ([Transformation with dbt](#transformation-with-dbt)). It starts only if `ingest_cloud` succeeded, because the external tables also show a session whose load did not finish.

| Input | Default | Meaning |
|-------|---------|---------|
| `season` | 2024 | Season to load (ignored if `session_key` is set) |
| `session_key` | empty | Load only this OpenF1 session |
| `mode` | `incremental` | `incremental` skips sessions that have a marker in the bucket, `full` rewrites them |
| `meeting_limit` | empty | Only the first N race weekends (small test runs, backfill) |

**Schedule:** every Monday 07:00 UTC, one hour after the local flow (the OpenF1 rate limit is per process and the concurrency limit per flow). The scheduled run uses `season` = 2024, the season the marts were checked with. For a live run of the current season, change the `inputs` of the trigger `monday_morning` to `season: "{{ trigger.date | date('yyyy') }}"` and run `docker compose restart kestra`. If Kestra was down at 07:00, it starts the missed run when it comes back up (seen once on 2026-12-10). **Concurrency:** one run at a time, a second one waits in the queue. **Retries:** `ingest_cloud` is tried up to 3 times with exponential backoff (30 s, then 60 s); `dbt_build` is not retried, because a failing test fails the same way again. **Rerun:** safe. A session with a marker is skipped (or overwritten whole with `mode` = `full`), and `dbt build` replaces every mart.

**When the flow fails:** a failed ingestion (after 3 attempts), a model that does not build, or a test with severity error makes the flow `FAILED`. The five known warnings of 2024 do not ([Data quality tests](#data-quality-tests)).

#### How the key reaches the containers

Kestra starts the task containers through the host's Docker socket, so the left side of a volume is a path **on the host**, resolved by the Docker daemon, not inside the Kestra container. The key is therefore never mounted into Kestra; Kestra only passes the path on.

- `GCP_KEY_FILE` in `.env` must be the **absolute** host path of the key (no `~`, no `$HOME`; neither compose nor the flow expands them). `docker-compose.yml` passes it to Kestra as `ENV_GCP_KEY_FILE`, together with `GCP_PROJECT_ID` and `GCS_BUCKET_NAME`.
- Each task mounts it read-only: `"{{ envs.gcp_key_file }}:/run/secrets/gcp-key.json:ro"`, and sets `GOOGLE_APPLICATION_CREDENTIALS=/run/secrets/gcp-key.json`.
- Kestra allows volume mounts only with `volume-enabled: true` for `io.kestra.plugin.scripts.runner.docker.Docker` (in `KESTRA_CONFIGURATION`, `docker-compose.yml`). Changes to `docker-compose.yml` or `.env` need `docker compose up -d` (a restart does not pick them up).
- The Docker socket gives Kestra control of the host's Docker, in effect root on the host (see [Orchestration and security](#known-limitations-and-risks)).

#### Run it

**Prerequisites:** the cloud part is set up: [Terraform applied](#apply), the [service account key](#credentials) created, and `GCP_PROJECT_ID`, `GCS_BUCKET_NAME` and `GCP_KEY_FILE` (absolute) set in `.env`. The dbt image needs about 1 GB more disk space.

```bash
# 1. Build both images and (re)start the stack; Kestra reads the GCP values from .env
docker compose up -d --build

# 2. After 30 to 60 seconds: one run for 2024 (prints the execution id)
curl -s -u admin@kestra.local:Kestra_local_dev1 -X POST \
  http://127.0.0.1:8080/api/v1/main/executions/f1rsa/f1_cloud_pipeline \
  -F season=2024
```

Open the run in the UI (Executions, `f1_cloud_pipeline`) or print its state with the id from step 2:

```bash
curl -s -u admin@kestra.local:Kestra_local_dev1 \
  http://127.0.0.1:8080/api/v1/main/executions/<execution-id> \
  | python3 -c "import sys, json; d = json.load(sys.stdin); print(d['state']['current'], [(t['taskId'], t['state']['current']) for t in d['taskRunList']])"
```

Expected after about 30 seconds, with the season 2024 already in the bucket: `SUCCESS [('ingest_cloud', 'SUCCESS'), ('dbt_build', 'SUCCESS')]`. The log of `ingest_cloud` ends with `0 loaded, 30 already loaded, 0 not ready, 0 failed`, the log of `dbt_build` with `Done. PASS=75 WARN=5 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=80`. On an empty bucket the first run loads the 30 sessions first (a few minutes). A rerun gives the same result.

> **The dbt project is copied into the image.** After every change under `transformation/dbt/` run `docker compose build dbt`, otherwise the flow runs the old models and tests.

#### A failing test makes the flow fail

To show it, add a test that always fails, rebuild the image and run the flow. The test is temporary: never commit it.

```bash
# 1. A singular test that returns one row, so it fails (severity error)
printf "select session_key from {{ ref('stg_openf1__sessions') }} limit 1\n" > transformation/dbt/tests/demo_fail.sql
docker compose build dbt
curl -s -u admin@kestra.local:Kestra_local_dev1 -X POST \
  http://127.0.0.1:8080/api/v1/main/executions/f1rsa/f1_cloud_pipeline -F season=2024
```

Expected: `FAILED [('ingest_cloud', 'SUCCESS'), ('dbt_build', 'FAILED')]`; the log of `dbt_build` shows `FAIL 1 demo_fail` and `Done. PASS=38 WARN=1 ERROR=1 SKIP=41 ... TOTAL=81`. Because the test is on a staging view, dbt skips every model and test downstream of it, and those marts keep the content of the last green run.

```bash
# 2. Remove the test, rebuild, run again: green
rm transformation/dbt/tests/demo_fail.sql
docker compose build dbt
curl -s -u admin@kestra.local:Kestra_local_dev1 -X POST \
  http://127.0.0.1:8080/api/v1/main/executions/f1rsa/f1_cloud_pipeline -F season=2024
```

Expected: `SUCCESS`, `PASS=75 WARN=5 ERROR=0`. `git status` must not show `demo_fail.sql` afterwards.

A failing ingestion stops the flow before dbt: with `season` = 1999 (no OpenF1 data), `ingest_cloud` fails after 3 attempts (about 1.5 minutes), `dbt_build` is never started and the run is `FAILED`.

---

## Troubleshooting

Each entry has the symptom as Docker or the CLI prints it, the cause and the fix. Entries marked *reproduced* were provoked and fixed on macOS while writing this guide.

### Ports in use (PostgreSQL 5432, Kestra 8080) — *reproduced*

Symptom: `docker compose up` stops with `ports are not available: exposing port TCP 127.0.0.1:5433 -> 127.0.0.1:0: listen tcp4 127.0.0.1:5433: bind: address already in use` (on some systems `Bind for 127.0.0.1:5432 failed: port is already allocated`).

Fix: change the published port in `.env` and start again. `POSTGRES_PORT=5433` moves PostgreSQL on the host (the containers keep using 5432 inside the network), `KESTRA_PORT=8081` moves the Kestra UI to http://localhost:8081.

```bash
docker compose up -d
```

For the host tests use the new port: `POSTGRES_PORT=5433 POSTGRES_HOST=localhost pytest ingestion -m integration` (after `set -a; source .env; set +a` it is already set). Free the old port instead if you can (`lsof -i :5432` on macOS and Linux).

### The container name is already in use — *reproduced*

Symptom: `Conflict. The container name "/f1_postgres" is already in use by container ...`. The containers have fixed names (`f1_postgres`, `f1_kestra`, ...), so only one copy of the stack can run on a host, for example not a second clone next to the first. Run `docker compose down` in the other copy, or `docker rm -f f1_postgres f1_kestra_postgres f1_kestra f1_ingestion f1_dbt`.

### Docker is not running, the disk is full, or the Docker socket is not reachable

- `Cannot connect to the Docker daemon` or `failed to connect to the docker API`: start Docker Desktop (macOS, Windows) or `sudo systemctl start docker` (Linux) and wait until `docker info` answers.
- **Disk full** — *reproduced*: while pulling the 4 GB Kestra image Docker Desktop stopped with `failed to register layer: ... read-only file system` and then `Docker Desktop is unable to start`, because the Mac had less than 1 GB free. Free several GB, quit Docker Desktop completely (kill leftover `com.docker.backend` processes if it does not start) and open it again; `docker compose up -d --build` continues with the layers already pulled.
- **Kestra needs the Docker socket** (`/var/run/docker.sock`, see `docker-compose.yml`) to start the ingestion containers. A flow task that fails with `Cannot connect to the Docker daemon` or `permission denied` means the socket is missing or not usable by the Kestra container (it runs as root).
  - *macOS:* in Docker Desktop, Settings > Advanced, enable "Allow the default Docker socket to be used" (the path `/var/run/docker.sock` must exist).
  - *Linux:* the socket is usually `root:docker`; running `docker` on the host as a normal user needs `sudo usermod -aG docker $USER` and a new login. With rootless Docker or Podman the socket is elsewhere (for example `$XDG_RUNTIME_DIR/docker.sock`): change the left side of the socket volume of the `kestra` service accordingly.
  - *Windows:* use Docker Desktop with the WSL 2 backend and run the commands in a WSL shell (or Git Bash). The `/var/run/docker.sock` volume is provided by Docker Desktop. Run on Windows 11 with Git Bash (F7); the key path needs the form described in the next entry.
  - Without the socket the quick path above (CLI through `docker compose exec`) still works; only the Kestra flow does not.
- The socket gives Kestra control of the host's Docker; see the limitations below and `docs/decisions.md` (M7).

### Windows: the key path in `GCP_KEY_FILE` — *reproduced*

Symptom: the Kestra task `ingest_cloud` fails (and is retried) with `java.lang.IllegalArgumentException: Error parsing Bind 'C:/Users/you/.config/f1-rsa/f1-pipeline-key.json:/run/secrets/gcp-key.json:ro'`. Kestra hands the volume string straight to the Docker daemon, and the colon after the drive letter breaks it. The `docker` CLI translates Windows paths, Kestra does not.

Fix: in `.env`, give the key path in the form under which Docker Desktop sees the Windows drives, then recreate the stack with `docker compose up -d` (a restart is not enough):

```bash
GCP_KEY_FILE=/run/desktop/mnt/host/c/Users/you/.config/f1-rsa/f1-pipeline-key.json
```

The same value works for the `docker compose run -v "$GCP_KEY_FILE:..."` commands of this guide. In **Git Bash**, prefix them with `MSYS_NO_PATHCONV=1`; otherwise Git Bash rewrites `/run/...` into a Windows path and Docker stops with `mkdir C:\Program Files\Git\run: Access is denied`:

```bash
MSYS_NO_PATHCONV=1 docker compose run --rm --no-deps \
  -v "$GCP_KEY_FILE:/run/secrets/gcp-key.json:ro" \
  ingestion python -m f1_ingest.cli --season 2024 --meeting-limit 1 --target cloud
```

### An API is not reachable, or answers 429 — *reproduced for the unreachable case*

OpenF1 and Jolpica are public community APIs. The client waits for `Retry-After` on a 429 (otherwise an exponential backoff with jitter), retries 5 times and then gives up. Symptom after the last retry:

```
WARNING f1_ingest.http: GET sessions {'year': 2024}: ConnectError: [Errno 111] Connection refused, retry 1/1 in 0.1s
ERROR f1_ingest: could not list sessions: GET sessions {'year': 2024} failed after 2 attempts: ConnectError: [Errno 111] Connection refused
```

The exit code is `1`. Nothing is half-loaded; run the same command again later (a session that failed is the only one repeated). If it happens repeatedly, check your network and proxy, and lower `OPENF1_REQUESTS_PER_MINUTE` or `JOLPICA_REQUESTS_PER_MINUTE` in `.env` (after changing `.env`, run `docker compose up -d` so the ingestion container is recreated). In Kestra the task is retried automatically (3 attempts, 30 s then 60 s) before the flow fails.

### The database was created before the init scripts changed

Symptom: `relation "raw.jolpica_results" does not exist` or a missing table in the check of step 5. PostgreSQL runs `db/init/*.sql` only when the data volume is empty, so a database created before a script was added keeps the old schema. Recreate it (**this deletes all loaded data**, a new load restores it): `docker compose down -v && docker compose up -d --build`.

### The flow is not in Kestra, or an edit does not show up

Flows are read from `flows/` at startup only. After editing a file in `flows/` run `docker compose restart kestra`. If the flow still does not show up (or keeps its old revision), the YAML was rejected: `docker compose logs kestra | grep -A3 "Unable to create flow"` prints the reason (Kestra 2.x spells for example `maxAttempts` and the input type `BOOL`).

### Start from scratch

```bash
docker compose down -v          # containers, network and all volumes (F1 data and Kestra history)
docker image rm f1-ingestion:local f1-dbt:local   # optional: also the locally built images
docker compose up -d --build
```

`docker compose down` without `-v` keeps the data.

### Where to find logs

| What | Where |
|------|-------|
| A CLI run | its own output (`docker compose exec ingestion python -m f1_ingest.cli ...`) |
| A Kestra run | the UI: Executions, the run, tab Logs (the CLI's INFO lines appear with level ERROR because Python logs to stderr; the task state is what counts); or `docker compose logs kestra` |
| PostgreSQL | `docker compose logs db` |
| Which sessions were attempted, when, and whether they succeeded | the table `meta.load_log` (queries above) |
| Container state | `docker compose ps -a` |

---

## Team responsibilities

| Area | Primary | Secondary |
|------|---------|-----------|
| Ingestion scripts & API clients | Raphael | Florentin |
| PostgreSQL schema & Docker Compose | Florentin | Raphael |
| Kestra orchestration | Raphael | Florentin |
| Terraform & GCP infrastructure | Florentin | Raphael |
| Transformation & data model | Raphael | Florentin |
| Documentation & architecture diagrams | Both | – |

---

## Project backlog (high-level)

| Week | Milestone | Key tasks | Status |
|------|-----------|-----------|--------|
| 3 | Pitch | Repository setup · API exploration · Architecture v0.1 | done |
| 4–5 | Midterm prep | Ingestion scripts · PostgreSQL schema · Docker Compose · Kestra flow | done (M1 to M7) |
| 6 | Midterm submission | Code freeze · Architecture v0.2 · README verification | done (M8), submission 22.10. |
| 7 | Midterm defence | Q&A | 29.10. |
| 8–10 | Cloud build | Terraform · GCS upload · BigQuery schema | done (F1 to F3) |
| 11–12 | Transformation | dbt models · DQ checks · partitioning decisions | done (F4, F5) |
| 13 | Final submission | End-to-end orchestration · full pipeline test · documentation · known limitations | F6 done; F7 done (architecture v1.0, clean-clone test on Windows, partitioning measured); submission 10.12., 20:00 |
| 14 | Final defence | Q&A | 17.12. |

---

## Known limitations and risks

The details and the reasons are in the "Known limits" of each entry in [docs/decisions.md](docs/decisions.md).

**Data sources**
- OpenF1 and Jolpica are unofficial, community-run APIs; downtime or schema changes are outside our control. Lap time data may be missing for DNFs, Safety Car periods or red-flagged sessions.
- OpenF1 documents no rate limit and sends no rate-limit headers. 24 requests per minute is our conservative assumption (the plan says 30). Jolpica documents 4 per second and 500 per hour and has announced lower limits; we use 6 per minute. A real 429 was not provoked, so its body and header are not verified.
- The rate limits are per process. Two clients at the same time (for example a manual CLI run next to a Kestra run) each get their own budget.
- Only Race and Sprint sessions are loaded by default (other types with `--session-type`). There is no load of `raw.meetings`, `weather` or `race_control` yet, and telemetry (car data at 3.7 Hz) is excluded for volume.
- Jolpica: only races and race results. Sprint results, qualifying, pit stops and standings are separate endpoints that are not loaded, so the points sum is lower than the championship (Verstappen 399 against 437 for 2024). All values stay strings in `raw` and are typed later.
- There is no mapping between OpenF1 and Jolpica identifiers yet (`driverId` against `driver_number`, `round` against `meeting_key`), so the two sources are not joined.
- Loading a season takes a few minutes (about 30 sessions at 8 seconds each) and a full backfill from 2023 is one run per season.

**Loading and reruns**
- One run at a time is assumed. At its start a run sets the `running` rows of other runs to `failed`, which would also close the rows of a run that is still working. Kestra enforces one run at a time (concurrency limit 1); two manual CLI runs in parallel are not prevented.
- Upserts only add and overwrite: records that an API deletes are not deleted here. A correction of already loaded data is picked up only by `--mode full`, because incremental runs skip loaded sessions and rounds.
- `date_end` (or the race start for Jolpica) in the past is our definition of "finished"; whether the API has finalised the data by then is not verified. `--mode full` repairs a session loaded too early.
- A session whose latest full reload failed still counts as loaded because of its earlier `success` rows; each endpoint is atomic, but the session may mix old and new data.
- `raw.pit` uses the entry timestamp as key: a timestamp that OpenF1 corrects later arrives as a second row and the old one stays (visible by a query).
- Transitive Python dependencies (httpcore, h11, certifi, ...) are not pinned; the direct dependencies, the base images and Kestra are.

**Transformation**
- `core.laps_enriched` is a view, computed on every query; that is fast at this size and would need a table or dbt model for much more data.
- Laps without a stint have no compound or tyre age (0.21 % of the laps of 2024, reported per session); nothing is guessed. Only 2024 was checked for the data patterns.
- `tyre_age_laps` is not on the same scale in all sessions: with a shared boundary lap the out lap has age 1, otherwise 0 (one lap, only for the first lap of each stint after the first). The "earliest stint" rule was verified against `/pit` for one session only.
- Lap times are not corrected for fuel load or traffic, so averages by tyre age mix these effects and degradation slopes are understated.
- The four points above describe the local view. For the cloud marts (details in [decisions.md](docs/decisions.md), F4): OpenF1 only, so there is no Jolpica data, no id mapping and no undercut mart; sessions whose load has not finished are visible; pit lane times include red flag waiting time; `mart_stint_degradation` is not fuel-corrected (use `slow_laps = 0`).

**Orchestration and security**
- Kestra starts the ingestion containers through `/var/run/docker.sock`. A root process with that socket controls the host's Docker, which is in effect root on the host. Mitigations: the UI and the database ports are bound to `127.0.0.1`, the UI needs a login, and only `flows/` is mounted (read-only). Not done: a socket proxy, rootless Docker. Volume mounts of flow tasks are enabled (`volume-enabled`) for the key of the cloud flow.
- The passwords in `.env.example` (database and Kestra login) are known local-development values and must not be used anywhere else.
- The schedule starts every Monday 06:00 UTC with the year of that day as season, so a race weekend of the old season that finishes after the last Monday of December is picked up only by a manual run with that season. There is no alerting on failure; the failed run is visible in the Kestra UI.
- Cloud flow (details in [decisions.md](docs/decisions.md), F6): a test that fails skips every model downstream, and those marts keep the content of the last green run; a test that fails on a mart comes after that mart was already replaced, so a red run does not mean "marts unchanged". One failed session fails the ingestion after its retries, and the marts are not refreshed in that run. The dbt project is copied into the image, so every change under `transformation/dbt/` needs `docker compose build dbt`. Without GCP configuration the stack starts and the local flow works, but the Monday run of the cloud flow fails. The scheduled run loads 2024 only; the season 2026 was never loaded or tested. Not verified: `session_key` in the cloud flow, whether Kestra repeats all missed schedules or only the last, and a run in a fresh Google Cloud project (the F7 clean-clone test used a fresh clone, not a fresh project).
- The cloud flow mounts the service account key into its task containers from a host path; anyone who can edit a flow can mount other host paths in the same way (the same root-equivalent access as the Docker socket).
- Flows are read at startup, so an edit needs `docker compose restart kestra`. The Kestra 2.x syntax differs from many online examples (see Troubleshooting). At startup Kestra logs that it "auto-installed" the `plugin-docker` artifact; the image already contains the plugin and the flow ran with that one, but we did not explain the message. Python logs go to stderr, so Kestra shows the CLI's INFO lines with level ERROR. Kestra also lists its own `tutorial` example flows.

**Environment and scope**
- Not part of the midterm: the cloud target, Terraform, the Cloud Storage and BigQuery layers, dbt and the marts `fct_*` and `dim_*` of the target data model.
- `db/init/` runs only on an empty volume and there is no migration tool: a schema change needs `docker compose down -v` (which deletes the data).
- The containers have fixed names, so only one copy of the stack runs per host.
- The integration tests need a PostgreSQL server (the compose database locally, a service in CI).
- Tested on macOS with Docker Desktop and, from a fresh clone, on Windows 11 with Docker Desktop and Git Bash (F7; the key path needs the Windows form in Troubleshooting). Linux is documented but untested by us; the first start pulls about 4 GB.

---

*Architecture v1.0 – 10.12.2026 (final submission)*
