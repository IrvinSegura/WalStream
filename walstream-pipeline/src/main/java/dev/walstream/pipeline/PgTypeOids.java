package dev.walstream.pipeline;

import java.util.Map;

/** OIDs of the built-in PostgreSQL types that {@link TypeConverter} types (from {@code pg_type}). */
final class PgTypeOids {

    static final long BOOL = 16;
    static final long BYTEA = 17;
    static final long CHAR = 18;
    static final long NAME = 19;
    static final long INT8 = 20;
    static final long INT2 = 21;
    static final long INT4 = 23;
    static final long TEXT = 25;
    static final long OID = 26;
    static final long JSON = 114;
    static final long FLOAT4 = 700;
    static final long FLOAT8 = 701;
    static final long BPCHAR = 1042;
    static final long VARCHAR = 1043;
    static final long DATE = 1082;
    static final long TIME = 1083;
    static final long TIMESTAMP = 1114;
    static final long TIMESTAMPTZ = 1184;
    static final long INTERVAL = 1186;
    static final long TIMETZ = 1266;
    static final long NUMERIC = 1700;
    static final long UUID = 2950;
    static final long JSONB = 3802;

    /** Each array type's element type, for the element types above. */
    private static final Map<Long, Long> ARRAY_ELEMENTS = Map.ofEntries(
            Map.entry(1000L, BOOL),
            Map.entry(1001L, BYTEA),
            Map.entry(1002L, CHAR),
            Map.entry(1003L, NAME),
            Map.entry(1016L, INT8),
            Map.entry(1005L, INT2),
            Map.entry(1007L, INT4),
            Map.entry(1009L, TEXT),
            Map.entry(1028L, OID),
            Map.entry(199L, JSON),
            Map.entry(1021L, FLOAT4),
            Map.entry(1022L, FLOAT8),
            Map.entry(1014L, BPCHAR),
            Map.entry(1015L, VARCHAR),
            Map.entry(1182L, DATE),
            Map.entry(1183L, TIME),
            Map.entry(1115L, TIMESTAMP),
            Map.entry(1185L, TIMESTAMPTZ),
            Map.entry(1187L, INTERVAL),
            Map.entry(1270L, TIMETZ),
            Map.entry(1231L, NUMERIC),
            Map.entry(2951L, UUID),
            Map.entry(3807L, JSONB));

    private PgTypeOids() {}

    /** The element type of a known array type, or {@code null} if {@code typeOid} is not one. */
    static Long arrayElement(long typeOid) {
        return ARRAY_ELEMENTS.get(typeOid);
    }
}
