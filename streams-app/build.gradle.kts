plugins {
    application
}

dependencies {
    // Shared data models
    implementation(project(":shared"))

    // Web UI static resources
    runtimeOnly(project(":web-ui"))

    // Kafka Streams
    implementation("org.apache.kafka:kafka-streams:3.6.1")

    // Confluent JSON Schema SerDe
    implementation("io.confluent:kafka-streams-json-schema-serde:7.5.3")

    // Javalin for REST/SSE
    implementation("io.javalin:javalin:6.1.3")

    // SLF4J logging
    implementation("org.slf4j:slf4j-api:2.0.11")
    implementation("ch.qos.logback:logback-classic:1.4.14")

    // CLI argument parsing
    implementation("info.picocli:picocli:4.7.5")

    // HTTP client for proxying requests
    implementation("com.squareup.okhttp3:okhttp:4.12.0")

    // Testing
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.1")
    testImplementation("org.apache.kafka:kafka-streams-test-utils:3.6.1")
    testImplementation("org.mockito:mockito-core:5.8.0")
    testImplementation("org.mockito:mockito-junit-jupiter:5.8.0")
    testImplementation("io.javalin:javalin-testtools:6.1.3")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

application {
    mainClass.set("com.confluent.demo.transcription.StreamsApp")
}
