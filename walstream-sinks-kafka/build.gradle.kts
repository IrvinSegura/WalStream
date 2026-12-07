// The Kafka sink, in a module of its own like every destination with dependencies of its own.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    api(project(":walstream-core"))
    // ChangeEventJson, the format every sink writes.
    implementation(project(":walstream-sinks"))
    implementation(libs.kafka.clients)
    constraints {
        // kafka-clients brings vulnerable codec versions; raise them to the patched ones.
        implementation(libs.lz4.java) { because("CVE-2026-106451") }
        implementation(libs.snappy.java) { because("CVE-2026-93451, CVE-2026-108106") }
    }
    testImplementation(testFixtures(project(":walstream-sinks")))
}
