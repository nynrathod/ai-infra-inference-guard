# ---------------------------------------------------------------------------
# Cloud Run demo stack — one-time bootstrap.
#
# This stack is deliberately separate from the Kubernetes stack in ../gcp:
# separate terraform directory, separate state, separate image repository,
# separate identities. Nothing here is applied to the cluster, and nothing in
# the cluster or in ../gcp reads anything here, so `just plan` / `just up` /
# `just down` keep their exact existing behaviour.
#
# What it creates (all free-to-hold or cents):
#   - project services for Cloud Run, Artifact Registry, Cloud Build and
#     Workload Identity Federation (API enablement is free);
#   - one Artifact Registry repository `inference-guard-demo` for the demo
#     image (NOT the Kubernetes stack's `inference-guard` repository, which
#     `just down` purges);
#   - a Workload Identity pool + provider that lets GitHub Actions deploy
#     keyless (no service account keys anywhere);
#   - a deploy service account with the minimum roles to push images and
#     manage the one Cloud Run service.
#
# It does NOT create the Cloud Run service itself: the service is deployed
# imperatively (cloudrun/deploy.sh or .github/workflows/cloudrun-demo.yml),
# so image tags never churn terraform state. Run `terraform init`, then
# `terraform plan`, then `terraform apply` once (or via the justfile:
# `just cloudrun-plan` and `just cloudrun-up`).
# ---------------------------------------------------------------------------

terraform {
  required_version = ">= 1.6.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.44"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

data "google_project" "this" {
  project_id = var.project_id
}

# The default compute service account runs the Cloud Run service and pulls
# the image from Artifact Registry at revision creation time.
data "google_compute_default_service_account" "default" {
  project = var.project_id
}

# --- Project services -------------------------------------------------------
# Free to enable. disable_on_destroy = false because the Kubernetes stack
# shares Cloud Build, Artifact Registry and IAM APIs: destroying this stack
# must never switch APIs off underneath it.

resource "google_project_service" "run" {
  service            = "run.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service" "artifactregistry" {
  service            = "artifactregistry.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service" "cloudbuild" {
  service            = "cloudbuild.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service" "iamcredentials" {
  service            = "iamcredentials.googleapis.com"
  disable_on_destroy = false
}

# --- Image repository -------------------------------------------------------

resource "google_artifact_registry_repository" "demo_images" {
  project       = var.project_id
  location      = var.region
  repository_id = var.image_repository
  description   = "inference-guard demo images (Cloud Run deployment)."
  format        = "DOCKER"

  depends_on = [google_project_service.artifactregistry]
}

# The Cloud Run runtime (default compute SA) needs to pull the image.
resource "google_artifact_registry_repository_iam_member" "runtime_reader" {
  project    = var.project_id
  location   = var.region
  repository = google_artifact_registry_repository.demo_images.name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${data.google_compute_default_service_account.default.email}"
}

# --- GitHub Actions deploy identity ------------------------------------------
# Keyless CI: GitHub's OIDC token federates to the deployer service account.
# The provider only accepts tokens from the configured repository; the
# attribute_condition additionally pins owner and repository, so no other
# GitHub repository can mint credentials for this pool.

resource "google_iam_workload_identity_pool" "demo" {
  project                   = var.project_id
  workload_identity_pool_id = "inference-guard-demo"
  display_name              = "inference-guard demo deploys"
}

resource "google_iam_workload_identity_pool_provider" "github" {
  project                            = var.project_id
  workload_identity_pool_id          = google_iam_workload_identity_pool.demo.workload_identity_pool_id
  workload_identity_pool_provider_id = "github"

  attribute_mapping = {
    "google.subject"       = "assertion.sub"
    "attribute.repository" = "assertion.repository"
    "attribute.owner"      = "assertion.repository_owner"
  }

  attribute_condition = "assertion.repository_owner == '${var.github_owner}' && assertion.repository == '${var.github_owner}/${var.github_repo}'"

  oidc {
    issuer_uri = "https://token.actions.githubusercontent.com"
  }
}

resource "google_service_account" "deployer" {
  project      = var.project_id
  account_id   = "inference-guard-demo-cd"
  display_name = "inference-guard demo deployer (GitHub Actions)"
}

# Deploy pipeline: push images and manage the one Cloud Run service.
resource "google_project_iam_member" "deployer_artifact_writer" {
  project = var.project_id
  role    = "roles/artifactregistry.writer"
  member  = "serviceAccount:${google_service_account.deployer.email}"
}

resource "google_project_iam_member" "deployer_run_admin" {
  project = var.project_id
  role    = "roles/run.admin"
  member  = "serviceAccount:${google_service_account.deployer.email}"
}

# Deploying a Cloud Run revision that runs under the default compute service
# account requires actAs on that account.
resource "google_service_account_iam_member" "deployer_actas_default" {
  service_account_id = data.google_compute_default_service_account.default.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.deployer.email}"
}

# Only tokens from the pool above (already conditioned to the one repository)
# may impersonate the deployer.
resource "google_service_account_iam_member" "deployer_wif" {
  service_account_id = google_service_account.deployer.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "principalSet://iam.googleapis.com/projects/${data.google_project.this.number}/locations/global/workloadIdentityPools/${google_iam_workload_identity_pool.demo.workload_identity_pool_id}/attribute.repository/${var.github_owner}/${var.github_repo}"
}
