# Values printed after `terraform apply` (or `just cloudrun-up`).
# wif_provider and deployer_email go into the GitHub repository secrets
# (GCP_WIF_PROVIDER and GCP_DEPLOY_SA); project/region/service are the
# remaining secrets the workflow needs.

output "wif_provider" {
  description = "Workload Identity provider GitHub Actions authenticates against (secret GCP_WIF_PROVIDER)."
  value       = "iam.googleapis.com/projects/${data.google_project.this.number}/locations/global/workloadIdentityPools/${google_iam_workload_identity_pool.demo.workload_identity_pool_id}/providers/${google_iam_workload_identity_pool_provider.github.workload_identity_pool_provider_id}"
}

output "deployer_email" {
  description = "Deploy service account GitHub Actions impersonates (secret GCP_DEPLOY_SA)."
  value       = google_service_account.deployer.email
}

output "service_name" {
  description = "Cloud Run service name for the demo gateway (secret GCP_SERVICE, if you prefer naming it over hardcoding)."
  value       = var.service_name
}

output "region" {
  description = "Region the service deploys to (secret GCP_REGION)."
  value       = var.region
}

output "image_registry_base" {
  description = "Base path of the demo image repository."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${var.image_repository}"
}

output "note" {
  description = "Reminder for the one manual step left after apply."
  value       = "Set the GitHub secrets GCP_WIF_PROVIDER, GCP_DEPLOY_SA, GCP_PROJECT_ID and GCP_REGION from these outputs, then push to main to deploy."
}
