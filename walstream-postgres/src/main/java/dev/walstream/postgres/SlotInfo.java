package dev.walstream.postgres;

import dev.walstream.core.Lsn;

/**
 * A replication slot as reported by {@code pg_replication_slots}.
 *
 * @param name the slot name
 * @param plugin the output plugin; WalStream needs {@code pgoutput}
 * @param type {@code logical} or {@code physical}
 * @param database the database a logical slot belongs to
 * @param active whether a connection is streaming from it right now
 * @param restartLsn the oldest WAL position the slot still needs; {@link Lsn#ZERO} if the slot
 *     was invalidated
 * @param confirmedFlushLsn the last position the consumer confirmed; streaming resumes there
 * @param walStatus {@code reserved}, {@code extended}, {@code unreserved} or {@code lost}
 * @param retainedWalBytes WAL kept on the server because of this slot
 * @param lagBytes WAL written since the consumer's last confirmed position: how far behind it is
 */
public record SlotInfo(
        String name,
        String plugin,
        String type,
        String database,
        boolean active,
        Lsn restartLsn,
        Lsn confirmedFlushLsn,
        String walStatus,
        long retainedWalBytes,
        long lagBytes) {}
