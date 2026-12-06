// The `walstream` command line tool.
plugins {
    id("walstream.java-conventions")
    application
}

dependencies {
    implementation(project(":walstream-core"))
    implementation(project(":walstream-pgoutput"))
    implementation(project(":walstream-postgres"))
    implementation(project(":walstream-engine"))
    implementation(project(":walstream-sinks"))
    implementation(project(":walstream-server"))
    // WalStreamCli.commandLine() returns a picocli CommandLine, so picocli is part of the API.
    api(libs.picocli)
    // Lettuce and the Kafka client bring slf4j-api without a binding; this sends their logs to
    // java.util.logging, where Netty's already go, instead of dropping them with a startup warning.
    runtimeOnly(libs.slf4j.jdk14)
}

application {
    applicationName = "walstream"
    mainClass = "dev.walstream.cli.WalStreamCli"
}

tasks.jar {
    manifest {
        attributes("Implementation-Version" to project.version)
    }
}
