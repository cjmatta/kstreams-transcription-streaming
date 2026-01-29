# Confluent Cloud API credentials
variable "confluent_cloud_api_key" {
  description = "Confluent Cloud API Key for Terraform provider"
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Confluent Cloud API Secret for Terraform provider"
  type        = string
  sensitive   = true
}

# Confluent Cloud environment and cluster
variable "environment_id" {
  description = "Confluent Cloud Environment ID"
  type        = string
}

variable "kafka_cluster_id" {
  description = "Confluent Cloud Kafka Cluster ID"
  type        = string
}

# Kafka API credentials (for topic management)
variable "kafka_api_key" {
  description = "Kafka API Key for topic management"
  type        = string
  sensitive   = true
}

variable "kafka_api_secret" {
  description = "Kafka API Secret for topic management"
  type        = string
  sensitive   = true
}

# Optional: Service account for API keys
variable "service_account_id" {
  description = "Service Account ID with prefix permissions (optional, for reference)"
  type        = string
  default     = ""
}
