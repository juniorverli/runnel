variable "project_id" {
  type        = string
  description = "GCP project ID with the Pub/Sub, Secret Manager, and Artifact Registry APIs enabled."
}

variable "name_prefix" {
  type        = string
  description = "Prefix for module-managed resource names. Use distinct prefixes for deployments in the same project."
  default     = "runnel"

  validation {
    condition     = can(regex("^[a-z][a-z0-9]*(-[a-z0-9]+)*$", var.name_prefix)) && length(var.name_prefix) <= 31 && !startswith(var.name_prefix, "goog")
    error_message = "Use 1 to 31 lowercase letters, digits, or single hyphens, starting with a letter and ending with a letter or digit. The prefix cannot start with goog."
  }
}

variable "artifact_registry_location" {
  type        = string
  description = "GCP location for the Docker repository, such as europe-west1."
}

variable "connections" {
  type = map(object({
    push_endpoint        = string
    ack_deadline_seconds = optional(number, 600)
    oidc_token = optional(object({
      service_account_email = string
      audience              = optional(string)
    }))
    dead_letter_topic     = optional(string)
    max_delivery_attempts = optional(number, 5)
    secrets               = optional(map(string), {})
  }))

  description = <<-EOT
    WARNING: a push subscription cannot send the serve token. `runnel serve`
    keeps /pubsub behind RUNNEL_SERVE_AUTH_TOKEN, and on Cloud Run the token
    is mandatory (K_SERVICE makes the default bind non-loopback), so a push to a Runnel Service answers 401 and Pub/Sub redelivers it. Until
    Google identity-token verification is added to Runnel, these subscriptions
    are not usable against a Service that has a token. The OIDC settings below
    only satisfy Cloud Run IAM, not Runnel.
    Connection IDs mapped to full HTTPS push URLs and secret names mapped to
    version numbers or "latest". Use /pubsub?connection=<id> for a shared
    Runnel host. Each connection gets its own topic and push subscription.
    The OIDC service account must be in the subscription project. Grant the
    Terraform identity actAs, allow Pub/Sub to mint tokens, and grant the
    service account permission to invoke the endpoint. For Cloud Run, set
    the OIDC audience to the service URL. If supplied, the
    dead-letter topic must already exist and Pub/Sub needs publisher access
    to that topic and subscriber access to the source subscription.
    Add secret versions separately and grant the runtime access to each
    secret it uses.
  EOT

  validation {
    condition = alltrue([
      for id, connection in var.connections :
      can(regex("^[a-z0-9]+(-[a-z0-9]+)*$", id)) &&
      length(id) <= 63 &&
      can(regex("^https://[^/[:space:]]+[^[:space:]]*$", connection.push_endpoint))
    ])
    error_message = "Connection IDs must use up to 63 lowercase letters, digits, or single hyphens, with no leading or trailing hyphen. Push endpoints must be HTTPS URLs."
  }

  validation {
    condition = alltrue(flatten([
      for connection in values(var.connections) : [
        for name, version in connection.secrets :
        can(regex("^[a-z0-9_]+(-[a-z0-9_]+)*$", name)) &&
        length(name) <= 63 &&
        can(regex("^(latest|[1-9][0-9]*)$", version))
      ]
    ]))
    error_message = "Secret names must use up to 63 lowercase letters, digits, underscores, or single hyphens, with no leading or trailing hyphen. Versions must be positive integers or latest."
  }
}
