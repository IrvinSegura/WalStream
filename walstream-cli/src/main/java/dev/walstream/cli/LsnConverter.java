package dev.walstream.cli;

import dev.walstream.core.Lsn;
import picocli.CommandLine.ITypeConverter;

/** Reads LSN options such as {@code 0/16B3748}. */
final class LsnConverter implements ITypeConverter<Lsn> {

    @Override
    public Lsn convert(String value) {
        return Lsn.parse(value);
    }
}
