// The Redis Streams sink, in a module of its own: Lettuce brings Netty and Reactor, which nothing
// else needs.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    api(project(":walstream-core"))
    // ChangeEventJson, the format every sink writes.
    implementation(project(":walstream-sinks"))
    implementation(libs.lettuce.core)
    testImplementation(testFixtures(project(":walstream-sinks")))
}
