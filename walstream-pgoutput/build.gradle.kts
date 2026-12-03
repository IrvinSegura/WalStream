// Decodes pgoutput's binary messages into typed records. Pure: no I/O and no dependencies but core.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    api(project(":walstream-core"))
}
