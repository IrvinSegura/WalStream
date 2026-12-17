import java.util.UUID

// End-to-end tests against a real PostgreSQL in Docker (Testcontainers).
plugins {
    id("walstream.java-conventions")
}

dependencies {
    testImplementation(project(":walstream-pgoutput"))
    testImplementation(project(":walstream-postgres"))
    // ReplicationConnectionIT drives WalStream's own replication client directly too.
    testImplementation(project(":walstream-pgwire"))
    testImplementation(project(":walstream-pipeline"))
    testImplementation(project(":walstream-sinks"))
    testImplementation(project(":walstream-sinks-redis"))
    testImplementation(project(":walstream-sinks-jdbc"))
    testImplementation(project(":walstream-sinks-kafka"))
    // TestEvents, for JdbcSinkIT's batches built by hand.
    testImplementation(testFixtures(project(":walstream-sinks")))
    testImplementation(project(":walstream-engine"))
    testImplementation(project(":walstream-server"))
    testImplementation(project(":walstream-cli"))
    testImplementation(project(":walstream-testkit"))
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.core)
    // NetworkChaosIT puts Toxiproxy between WalStream and PostgreSQL, and the webhook.
    testImplementation(libs.testcontainers.toxiproxy)
    // A real broker for KafkaSinkIT, and the client to read back what it wrote.
    testImplementation(libs.testcontainers.kafka)
    testImplementation(libs.kafka.clients)
    // Reads back what RedisStreamSinkIT wrote.
    testImplementation(libs.lettuce.core)
    testImplementation(libs.awaitility)
}

tasks.test {
    // Their outcome depends on Docker, the network and timing, which Gradle cannot see as inputs:
    // a result reused from the build cache or an earlier run would hide a test that fails only sometimes.
    outputs.cacheIf { false }
    outputs.upToDateWhen { false }
    // The throwaway container's password. The CLI only reads passwords from the environment,
    // so the CLI tests pass this variable's name with --password-env.
    // Random, since Testcontainers publishes the container's port on every interface while tests run.
    environment("WALSTREAM_IT_PASSWORD", UUID.randomUUID().toString())
    // The admin API's token in WalStreamApplicationIT, which the server too reads only from the environment.
    environment("WALSTREAM_IT_ADMIN_TOKEN", "walstream-integration-test-admin-token")
    // `-Pwalstream.chaos.restarts=100` makes CrashRecoveryIT kill and restart WalStream 100 times.
    providers.gradleProperty("walstream.chaos.restarts").orNull?.let { restarts ->
        systemProperty("walstream.chaos.restarts", restarts)
        outputs.upToDateWhen { false }
    }
}

// `-Pwalstream.golden.dir=<dir>` turns on GoldenFileCapture, which rewrites the decoder's golden
// files from a real PostgreSQL. Without it the capture is skipped.
providers.gradleProperty("walstream.golden.dir").orNull?.let { dir ->
    tasks.test {
        systemProperty("walstream.golden.dir", dir)
        outputs.upToDateWhen { false }
    }
}
