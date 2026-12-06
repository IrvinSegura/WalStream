// The JDBC sink, in a module of its own like every destination with dependencies of its own.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    api(project(":walstream-core"))
    // ChangeEventJson, the format every sink writes.
    implementation(project(":walstream-sinks"))
    // PostgresUrl: the source's URL and TLS rules, which the destination follows too.
    implementation(project(":walstream-postgres"))
    implementation(libs.postgresql)
    testImplementation(testFixtures(project(":walstream-sinks")))
}
