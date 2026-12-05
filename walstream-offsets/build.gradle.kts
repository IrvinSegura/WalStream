// Which WAL position is safe to confirm to PostgreSQL. Pure: no I/O and no dependencies but core.
plugins {
    id("walstream.java-conventions")
}

dependencies {
    api(project(":walstream-core"))
}
