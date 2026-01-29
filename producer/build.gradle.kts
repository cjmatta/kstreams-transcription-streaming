plugins {
    application
}

dependencies {
    // Kafka clients
    implementation("org.apache.kafka:kafka-clients:3.6.1")

    // Confluent JSON Schema Serializer
    implementation("io.confluent:kafka-json-schema-serializer:7.5.3")

    // Jackson for JSON processing
    implementation("com.fasterxml.jackson.core:jackson-databind:2.16.1")

    // SLF4J logging
    implementation("org.slf4j:slf4j-api:2.0.11")
    implementation("ch.qos.logback:logback-classic:1.4.14")

    // CLI argument parsing
    implementation("info.picocli:picocli:4.7.5")

    // Testing
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.1")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

application {
    mainClass.set("com.confluent.demo.transcription.ProducerApp")
}
