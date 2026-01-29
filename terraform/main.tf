terraform {
  required_version = ">= 1.0"

  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "~> 2.0"
    }
  }
}

# Configure the Confluent Provider
provider "confluent" {
  cloud_api_key    = var.confluent_cloud_api_key
  cloud_api_secret = var.confluent_cloud_api_secret
}

# Reference existing environment
data "confluent_environment" "demo" {
  id = var.environment_id
}

# Reference existing Kafka cluster
data "confluent_kafka_cluster" "demo" {
  id = var.kafka_cluster_id
  environment {
    id = data.confluent_environment.demo.id
  }
}

# Create the transcription-segments topic
resource "confluent_kafka_topic" "segments" {
  kafka_cluster {
    id = data.confluent_kafka_cluster.demo.id
  }

  topic_name       = "transcription-segments"
  partitions_count = 6
  rest_endpoint    = data.confluent_kafka_cluster.demo.rest_endpoint

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "86400000" # 1 day
  }

  credentials {
    key    = var.kafka_api_key
    secret = var.kafka_api_secret
  }
}

# Reference the service account
data "confluent_service_account" "demo" {
  id = var.service_account_id
}

# Role binding: DeveloperRead on consumer group prefix (for Kafka Streams)
resource "confluent_role_binding" "streams_group_read" {
  principal   = "User:${data.confluent_service_account.demo.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${data.confluent_kafka_cluster.demo.rbac_crn}/kafka=${data.confluent_kafka_cluster.demo.id}/group=transcription-*"
}

# Role binding: DeveloperRead on topic prefix
resource "confluent_role_binding" "topic_read" {
  principal   = "User:${data.confluent_service_account.demo.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${data.confluent_kafka_cluster.demo.rbac_crn}/kafka=${data.confluent_kafka_cluster.demo.id}/topic=transcription-*"
}

# Role binding: DeveloperWrite on topic prefix (for changelog/repartition topics)
resource "confluent_role_binding" "topic_write" {
  principal   = "User:${data.confluent_service_account.demo.id}"
  role_name   = "DeveloperWrite"
  crn_pattern = "${data.confluent_kafka_cluster.demo.rbac_crn}/kafka=${data.confluent_kafka_cluster.demo.id}/topic=transcription-*"
}
