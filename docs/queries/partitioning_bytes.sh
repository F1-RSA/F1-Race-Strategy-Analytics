#!/usr/bin/env bash
# Bytes processed by the same queries on fct_laps (partitioned by season, clustered by session_key
# and driver_number) and on an unpartitioned copy of the same rows. Needs `bq` logged in, a built
# fct_laps and GCP_PROJECT_ID. The copy is removed at the end.
#
#   bash docs/queries/partitioning_bytes.sh
set -euo pipefail

: "${GCP_PROJECT_ID:?set GCP_PROJECT_ID}"
BQ=(bq --project_id="$GCP_PROJECT_ID" --location=europe-west6)
PARTITIONED="f1_marts.fct_laps"
PLAIN="f1_staging.tmp_fct_laps_unpartitioned"

"${BQ[@]}" query --use_legacy_sql=false --format=none \
  "CREATE OR REPLACE TABLE $PLAIN AS SELECT * FROM $PARTITIONED"
trap '"${BQ[@]}" rm -f -t "$PLAIN"' EXIT

filters=(
  "TRUE"
  "season = 2024"
  "season = 2024 AND session_key = 9472"
  "season = 2024 AND session_key = 9472 AND driver_number = 1"
)

printf '%-62s %-12s %15s %15s\n' filter table bytes_processed bytes_billed
for filter in "${filters[@]}"; do
  for table in "$PLAIN" "$PARTITIONED"; do
    job="f1_partitioning_$(date +%s)_$RANDOM"
    # A real run without cache: a dry run does not show what clustering saves.
    "${BQ[@]}" query --use_legacy_sql=false --use_cache=false --format=none --job_id="$job" \
      "SELECT AVG(lap_duration_s) FROM $table WHERE $filter"
    label=$([ "$table" = "$PLAIN" ] && echo plain || echo partitioned)
    "${BQ[@]}" show --format=json -j "$job" | python3 -c '
import json, sys
q = json.load(sys.stdin)["statistics"]["query"]
print("%-62s %-12s %15s %15s" % (sys.argv[1], sys.argv[2], q["totalBytesProcessed"], q["totalBytesBilled"]))
' "$filter" "$label"
  done
done
