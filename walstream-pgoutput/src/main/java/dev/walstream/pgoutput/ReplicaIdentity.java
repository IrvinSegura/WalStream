package dev.walstream.pgoutput;

/** A table's replica identity: what the old row of an {@code Update} or {@code Delete} holds. */
public enum ReplicaIdentity {
    /** The primary key columns ({@code d}). */
    DEFAULT('d'),
    /** Nothing ({@code n}); such a table cannot publish updates or deletes. */
    NOTHING('n'),
    /** The whole row ({@code f}). */
    FULL('f'),
    /** The columns of a chosen unique index ({@code i}). */
    INDEX('i');

    private final char code;

    ReplicaIdentity(char code) {
        this.code = code;
    }

    /** The code stored in {@code pg_class.relreplident} and sent in {@code Relation} messages. */
    public char code() {
        return code;
    }

    /** @throws ProtocolException if {@code code} is not one of {@code d n f i} */
    public static ReplicaIdentity fromCode(char code) {
        for (ReplicaIdentity identity : values()) {
            if (identity.code == code) {
                return identity;
            }
        }
        throw new ProtocolException("Unknown replica identity '" + code + "'");
    }
}
