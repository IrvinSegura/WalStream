// Performance numbers: JMH microbenchmarks of the hot path (decode, assemble, serialize) and an
// end-to-end load test against a PostgreSQL in Docker. Neither runs as part of `build`.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    implementation(project(":walstream-core"))
    implementation(project(":walstream-pgoutput"))
    implementation(project(":walstream-pipeline"))
    implementation(project(":walstream-sinks"))
    implementation(project(":walstream-sinks-redis"))
    implementation(project(":walstream-engine"))
    implementation(project(":walstream-testkit"))
    implementation(libs.jmh.core)
    annotationProcessor(libs.jmh.generator.annprocess)
}

// `./gradlew :walstream-benchmarks:jmh`, with JMH's own options in -Pwalstream.jmh.args="...":
// for example "-f 1 -wi 2 -i 3 DecoderBenchmark" for a quick look. Three forks by default, and
// the GC profiler, which reports the bytes allocated per operation. Results land in build/results/jmh.
tasks.register<JavaExec>("jmh") {
    group = "benchmark"
    description = "Runs the JMH microbenchmarks."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "org.openjdk.jmh.Main"
    val extraArgs = providers.gradleProperty("walstream.jmh.args").map { it.split(" ").filter(String::isNotBlank) }
    val resultFile = layout.buildDirectory.file("results/jmh/results.json").map { it.asFile }
    argumentProviders.add(CommandLineArgumentProvider {
        listOf("-prof", "gc", "-rf", "json", "-rff", resultFile.get().absolutePath) +
            extraArgs.getOrElse(emptyList())
    })
    doFirst { resultFile.get().parentFile.mkdirs() }
    outputs.upToDateWhen { false }
}

// `./gradlew :walstream-benchmarks:loadTest` (needs Docker), sized with -Pwalstream.load.*
// properties (see LoadTest). Prints a Markdown report, also written to build/results/load-test.
tasks.register<JavaExec>("loadTest") {
    group = "benchmark"
    description = "Runs the end-to-end load test against PostgreSQL in Docker."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "dev.walstream.benchmarks.load.LoadTest"
    // A larger heap for big-transaction-rows: -Pwalstream.load.heap=4g.
    maxHeapSize = providers.gradleProperty("walstream.load.heap").getOrElse("1g")
    val settings = providers.gradlePropertiesPrefixedBy("walstream.load.")
    val report = layout.buildDirectory.file("results/load-test/results.md").map { it.asFile.absolutePath }
    jvmArgumentProviders.add(CommandLineArgumentProvider {
        settings.get().map { (key, value) -> "-D$key=$value" } + "-Dwalstream.load.report=${report.get()}"
    })
    outputs.upToDateWhen { false }
}
