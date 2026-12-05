package dev.walstream.postgres;

/** Whether a table can be streamed, as checked before it is added to a publication. */
public enum TableStatus {

    /** The table exists and has a usable replica identity. */
    READY,

    /** No such table (or it is a view or another kind of relation). */
    NOT_FOUND,

    /**
     * Neither a primary key, a replica identity index nor {@code REPLICA IDENTITY FULL}. Once the
     * table is in a publication that publishes updates and deletes, PostgreSQL rejects every
     * {@code UPDATE} and {@code DELETE} on it, so the application breaks.
     */
    NO_REPLICA_IDENTITY
}
