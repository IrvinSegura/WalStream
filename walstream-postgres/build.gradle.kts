// Everything that talks to PostgreSQL: slots, publications and the replication stream.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    api(project(":walstream-core"))
    // No pgjdbc type is part of this module's API, so consumers cannot import the driver.
    implementation(libs.postgresql)
    // The replication protocol written by hand, the alternative to pgjdbc's for the stream.
    implementation(project(":walstream-pgwire"))
}
