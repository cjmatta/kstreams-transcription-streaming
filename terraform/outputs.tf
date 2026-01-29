# Output the bootstrap servers for the Kafka cluster
output "bootstrap_servers" {
  description = "Kafka cluster bootstrap servers"
  value       = data.confluent_kafka_cluster.demo.bootstrap_endpoint
}

# Output the REST endpoint for topic management
output "rest_endpoint" {
  description = "Kafka cluster REST endpoint"
  value       = data.confluent_kafka_cluster.demo.rest_endpoint
}

# Output the topic name
output "topic_name" {
  description = "Name of the created Kafka topic"
  value       = confluent_kafka_topic.segments.topic_name
}

# Output the topic partition count
output "topic_partitions" {
  description = "Number of partitions for the topic"
  value       = confluent_kafka_topic.segments.partitions_count
}
