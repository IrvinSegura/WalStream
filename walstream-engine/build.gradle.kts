// Runs change data capture end to end: reads the slot, turns its messages into transactions,
// hands them to the sinks and confirms to PostgreSQL what every sink delivered.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    // CaptureEngine takes a SourceConfig and sinks, and run() throws DeliveryException.
    api(project(":walstream-core"))
    api(project(":walstream-postgres"))
    api(project(":walstream-sinks"))
    implementation(project(":walstream-pgoutput"))
    // Callers build an EventTransformer to filter, mask and rename.
    api(project(":walstream-pipeline"))
    implementation(project(":walstream-offsets"))
    testImplementation(project(":walstream-testkit"))
    testImplementation(libs.awaitility)
}
