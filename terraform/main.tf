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
