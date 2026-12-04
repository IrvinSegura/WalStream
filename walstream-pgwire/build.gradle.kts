// The PostgreSQL wire protocol, written by hand on Netty, for what logical replication needs:
// TLS, the startup, SCRAM-SHA-256 and MD5, IDENTIFY_SYSTEM and START_REPLICATION in CopyBoth mode.
// Nothing here depends on pgjdbc or on the rest of WalStream.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    implementation(libs.netty.handler)
}
