# Variables of the Cloud Run demo bootstrap. project_id and region are the
# SAME values the Kubernetes stack (infra/gcp) uses — the demo lives beside
# it in one project; no second project, billing account or org is involved.

variable "project_id" {
  description = "GCP project id (same project as the Kubernetes stack)."
  type        = string
}

variable "region" {
  description = "GCP region for the Artifact Registry repository and the Cloud Run service (same region as the Kubernetes stack)."
  type        = string
  default     = "us-central1"
}

variable "github_owner" {
  description = "GitHub user or organization allowed to deploy (Workload Identity Federation)."
  type        = string
}

variable "github_repo" {
  description = "GitHub repository allowed to deploy (Workload Identity Federation)."
  type        = string
}

variable "service_name" {
  description = "Cloud Run service name for the demo gateway."
  type        = string
  default     = "inference-guard-gateway"
}

variable "image_repository" {
  description = "Artifact Registry repository for the demo image. Intentionally different from the Kubernetes stack's 'inference-guard' repository so `just down` (which purges that one) can never delete the demo images."
  type        = string
  default     = "inference-guard-demo"
}
