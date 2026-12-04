# Raw layer in BigQuery (F3): one external table per OpenF1 endpoint over the raw zone that the
# cloud ingestion writes (F2). BigQuery reads the NDJSON objects at query time, so new sessions
# are queryable as soon as their objects exist; there is no load step.
#
# Object layout (ingestion/f1_ingest/sinks/gcs.py, data_name):
#   raw/source=openf1/endpoint=<endpoint>/season=<year>/session_key=<key>/data.json
locals {
  openf1_endpoints = ["sessions", "drivers", "laps", "stints", "pit"]
  raw_prefix       = "gs://${google_storage_bucket.raw.name}/raw/source=openf1/endpoint="
}

resource "google_bigquery_table" "openf1_raw" {
  for_each = toset(local.openf1_endpoints)

  dataset_id  = google_bigquery_dataset.this["f1_raw"].dataset_id
  table_id    = "openf1_${each.value}"
  description = "OpenF1 /${each.value} as loaded by the cloud ingestion: one row per API record. Partition columns season and session_key come from the object path."
  labels      = var.labels

  # An external table holds no data; recreating it loses nothing.
  deletion_protection = false

  external_data_configuration {
    source_format = "NEWLINE_DELIMITED_JSON"
    source_uris   = ["${local.raw_prefix}${each.value}/*"]
    autodetect    = false

    # Explicit schema without session_key: the key is a path partition and must not also be a
    # column of the files. Fields the schema does not list (session_key, segments_sector_*,
    # fields OpenF1 may add later) are skipped instead of failing the query.
    schema                = file("${path.module}/schemas/openf1_${each.value}.json")
    ignore_unknown_values = true

    # Typed partition keys from the path. Queries that filter on session_key or season only
    # read the matching objects.
    hive_partitioning_options {
      mode                     = "CUSTOM"
      source_uri_prefix        = "${local.raw_prefix}${each.value}/{season:INTEGER}/{session_key:INTEGER}"
      require_partition_filter = false
    }
  }
}
