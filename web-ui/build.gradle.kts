plugins {
    java
}

// The web-ui module contains static resources (HTML, CSS, JS)
// These are served by the streams-app via Javalin
// This module primarily exists for organization and potential future build steps

dependencies {
    // Testing
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.1")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// Task to copy static resources to streams-app if needed
tasks.register<Copy>("copyToStreamsApp") {
    from("src/main/resources/static")
    into("${project(":streams-app").projectDir}/src/main/resources/static")
}
