// Turns decoded pgoutput messages into change events: tracks table schemas, types the values
// and groups the changes of each transaction. Pure: no I/O.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    // TransactionAssembler takes pgoutput messages and returns core events.
    api(project(":walstream-core"))
    api(project(":walstream-pgoutput"))
}
