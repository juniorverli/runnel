output "topic_ids" {
  description = "Pub/Sub topic resource IDs keyed by pipeline ID."
  value       = { for id, topic in google_pubsub_topic.pipeline : id => topic.id }
}

output "subscription_ids" {
  description = "Pub/Sub push subscription resource IDs keyed by pipeline ID."
  value       = { for id, subscription in google_pubsub_subscription.pipeline : id => subscription.id }
}

output "secret_references" {
  description = "Versioned Secret Manager references keyed by pipeline ID and secret name."
  value = {
    for id, pipeline in var.pipelines : id => {
      for name, version in pipeline.secrets :
      name => "${google_secret_manager_secret.pipeline["${id}/${name}"].id}/versions/${version}"
    }
  }
}

output "artifact_registry_docker_uri" {
  description = "Docker repository URI prefix to use when tagging Runnel images."
  value       = "${google_artifact_registry_repository.runnel.location}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.runnel.repository_id}"
}
