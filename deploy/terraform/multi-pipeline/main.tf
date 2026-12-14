terraform {
  required_version = ">= 1.3"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 6.0"
    }
  }
}

resource "google_pubsub_topic" "pipeline" {
  for_each = var.pipelines

  project = var.project_id
  name    = "${var.name_prefix}--${each.key}"
}

# These push subscriptions cannot send the Runnel serve token (X-Runnel-Token), and `runnel serve`
# keeps /pubsub behind that token. See the warning on var.pipelines.
resource "google_pubsub_subscription" "pipeline" {
  for_each = var.pipelines

  project = var.project_id
  name    = "${var.name_prefix}--${each.key}-push"
  topic   = google_pubsub_topic.pipeline[each.key].id

  ack_deadline_seconds = each.value.ack_deadline_seconds

  expiration_policy {
    ttl = ""
  }

  push_config {
    push_endpoint = each.value.push_endpoint

    dynamic "oidc_token" {
      for_each = each.value.oidc_token[*]

      content {
        service_account_email = oidc_token.value.service_account_email
        audience              = oidc_token.value.audience
      }
    }
  }

  dynamic "dead_letter_policy" {
    for_each = each.value.dead_letter_topic[*]

    content {
      dead_letter_topic     = dead_letter_policy.value
      max_delivery_attempts = each.value.max_delivery_attempts
    }
  }
}

locals {
  pipeline_secrets = {
    for secret in flatten([
      for pipeline_id, pipeline in var.pipelines : [
        for name in keys(pipeline.secrets) : {
          key       = "${pipeline_id}/${name}"
          secret_id = "${var.name_prefix}--${pipeline_id}--${name}"
        }
      ]
    ]) : secret.key => secret.secret_id
  }
}

resource "google_secret_manager_secret" "pipeline" {
  for_each = local.pipeline_secrets

  project   = var.project_id
  secret_id = each.value

  replication {
    auto {}
  }
}

resource "google_artifact_registry_repository" "runnel" {
  project       = var.project_id
  location      = var.artifact_registry_location
  repository_id = "${var.name_prefix}-runnel"
  description   = "Runnel container images"
  format        = "DOCKER"
}
