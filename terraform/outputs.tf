output "project_id" {
  description = "Project the resources were created in."
  value       = var.project_id
}

output "bucket_name" {
  description = "Raw zone bucket (GCS_BUCKET for the cloud ingestion)."
  value       = google_storage_bucket.raw.name
}

output "datasets" {
  description = "BigQuery dataset IDs per layer."
  value       = { for k, d in google_bigquery_dataset.this : k => d.dataset_id }
}

output "raw_tables" {
  description = "External tables of the raw layer, as project.dataset.table per OpenF1 endpoint."
  value       = { for k, t in google_bigquery_table.openf1_raw : k => "${var.project_id}.${t.dataset_id}.${t.table_id}" }
}

output "service_account_email" {
  description = "Service account the pipeline runs as."
  value       = google_service_account.pipeline.email
}

output "region" {
  description = "Location of the bucket and the datasets."
  value       = var.region
}
