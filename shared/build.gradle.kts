plugins {
    `java-library`
}

val confluentVersion = "8.1.1"

dependencies {
    // Jackson for JSON processing and annotations
    api("com.fasterxml.jackson.core:jackson-databind:2.16.1")
    api("com.fasterxml.jackson.core:jackson-annotations:2.16.1")

    // Kafka clients for base configuration classes
    api("org.apache.kafka:kafka-clients:4.1.0")

    // Confluent JSON Schema Serde (integrates with Schema Registry)
    api("io.confluent:kafka-streams-json-schema-serde:$confluentVersion")
    api("io.confluent:kafka-json-schema-serializer:$confluentVersion")

    // Testing
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.1")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
