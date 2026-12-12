output "topic_ids" {
  description = "Pub/Sub topic resource IDs keyed by connection ID."
  value       = { for id, topic in google_pubsub_topic.connection : id => topic.id }
}

output "subscription_ids" {
  description = "Pub/Sub push subscription resource IDs keyed by connection ID."
  value       = { for id, subscription in google_pubsub_subscription.connection : id => subscription.id }
}

output "secret_references" {
  description = "Versioned Secret Manager references keyed by connection ID and secret name."
  value = {
    for id, connection in var.connections : id => {
      for name, version in connection.secrets :
      name => "${google_secret_manager_secret.connection["${id}/${name}"].id}/versions/${version}"
    }
  }
}

output "artifact_registry_docker_uri" {
  description = "Docker repository URI prefix to use when tagging Runnel images."
  value       = "${google_artifact_registry_repository.runnel.location}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.runnel.repository_id}"
}
