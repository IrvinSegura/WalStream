// The Kafka sink, in a module of its own like every destination with dependencies of its own.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    api(project(":walstream-core"))
    // ChangeEventJson, the format every sink writes.
    implementation(project(":walstream-sinks"))
    implementation(libs.kafka.clients)
    testImplementation(testFixtures(project(":walstream-sinks")))
}
