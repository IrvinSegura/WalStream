package dev.walstream.cli;

import dev.walstream.core.schema.TableId;
import picocli.CommandLine.ITypeConverter;

/** Reads {@code schema.table} options; picocli reports the exception message on bad input. */
final class TableIdConverter implements ITypeConverter<TableId> {

    @Override
    public TableId convert(String value) {
        return TableId.parse(value);
    }
}
