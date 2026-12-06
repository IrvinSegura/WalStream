// Test helpers shared by the test suites of other modules.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    // RecordingSink implements the core Sink interface.
    api(project(":walstream-core"))
    api(platform(libs.testcontainers.bom))
    api(libs.testcontainers.postgresql)
}
