// Runs WalStream as a service: reads the YAML configuration, builds the sinks, runs the capture
// engine, and serves the admin API and Prometheus metrics.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    // WalStreamApplication hands out the engine's status types.
    api(project(":walstream-engine"))
    implementation(project(":walstream-postgres"))
    implementation(project(":walstream-pipeline"))
    implementation(project(":walstream-sinks"))
    implementation(project(":walstream-sinks-redis"))
    implementation(project(":walstream-sinks-jdbc"))
    implementation(project(":walstream-sinks-kafka"))
    implementation(libs.jackson.databind)
    implementation(libs.jackson.dataformat.yaml)
    implementation(libs.micrometer.core)
    implementation(libs.micrometer.registry.prometheus)
    testImplementation(libs.awaitility)
}
