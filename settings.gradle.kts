rootProject.name = "walstream"

dependencyResolutionManagement {
    repositoriesMode = RepositoriesMode.FAIL_ON_PROJECT_REPOS
    repositories {
        mavenCentral()
    }
}

include(
    "walstream-core",
    "walstream-pgoutput",
    "walstream-pgwire",
    "walstream-postgres",
    "walstream-pipeline",
    "walstream-offsets",
    "walstream-sinks",
    "walstream-sinks-redis",
    "walstream-sinks-jdbc",
    "walstream-sinks-kafka",
    "walstream-engine",
    "walstream-server",
    "walstream-cli",
    "walstream-testkit",
    "walstream-benchmarks",
    "walstream-integration-tests",
)
