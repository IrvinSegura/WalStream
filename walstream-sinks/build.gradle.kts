// Where change events go: stdout, a JSON Lines file or a webhook, through a dispatcher with
// bounded queues, partitions, retries and dead letter queues. The Redis sink has a module of its
// own (walstream-sinks-redis), so this one does not pull in Netty and Reactor.
plugins {
    id("walstream.java-conventions")
    // TestEvents, shared with the tests of the other sink modules.
    `java-test-fixtures`
}

dependencies {
    api(project(":walstream-core"))
    implementation(libs.jackson.core)
}
