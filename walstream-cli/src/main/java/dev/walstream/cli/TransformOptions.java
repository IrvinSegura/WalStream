package dev.walstream.cli;

import dev.walstream.core.schema.TableId;
import dev.walstream.pipeline.EventTransformer;
import dev.walstream.pipeline.Masking;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;

/**
 * Options that filter, mask and rename events before they are printed. Tables are
 * {@code schema.table}, as in PostgreSQL; every option can be repeated.
 */
final class TransformOptions {

    @Option(names = "--exclude-table", paramLabel = "TABLE", converter = TableIdConverter.class,
            description = "Drop every event of this table.")
    List<TableId> excludedTables = new ArrayList<>();

    @Option(names = "--exclude-columns", paramLabel = "TABLE:COLUMNS",
            description = "Leave these columns out of every event, as schema.table:column1,column2.")
    List<String> excludedColumns = new ArrayList<>();

    @Option(names = "--mask", paramLabel = "TABLE:COLUMNS[:STRATEGY]",
            description = "Mask these columns, as schema.table:column1,column2:strategy. Strategies: hash (the"
                    + " default), the HMAC-SHA256 of the value under the key in --mask-key-env, the same for equal"
                    + " values; redact, NULL.")
    List<String> masks = new ArrayList<>();

    // Like the database password, the key is only read from the environment.
    @Option(names = "--mask-key-env", defaultValue = Masking.DEFAULT_KEY_ENV,
            description = "Environment variable that holds the key of --mask hash, at least 16 bytes."
                    + " Default: ${DEFAULT-VALUE}")
    String maskKeyEnv;

    @Option(names = "--rename-table", paramLabel = "TABLE=NEW_TABLE",
            description = "Name this table differently in every event, as schema.table=schema.new_name.")
    List<String> renamedTables = new ArrayList<>();

    @Option(names = "--rename-column", paramLabel = "TABLE:COLUMN=NEW_COLUMN",
            description = "Name this column differently in every event, as schema.table:column=new_name.")
    List<String> renamedColumns = new ArrayList<>();

    /**
     * The transformer these options describe.
     *
     * @throws ParameterException if an option is malformed, the rules contradict each other, or
     *     the masking key is missing or too short
     */
    EventTransformer toTransformer(CommandSpec spec) {
        try {
            EventTransformer.Builder builder = EventTransformer.builder();
            excludedTables.forEach(builder::excludeTable);
            for (String option : excludedColumns) {
                String[] parts = split(option, ':', 2, "--exclude-columns", "schema.table:column1,column2");
                builder.excludeColumns(TableId.parse(parts[0]), columns(parts[1]));
            }
            // One hash strategy for every --mask: the key is read once.
            Map<String, Masking> hashes = new HashMap<>(1);
            for (String option : masks) {
                String[] parts = option.split(":", -1);
                if (parts.length < 2 || parts.length > 3) {
                    throw invalid("--mask", option, "schema.table:column1,column2[:hash|redact]");
                }
                String strategy = parts.length == 3 ? parts[2] : Masking.HASH;
                Masking masking = Masking.byName(strategy,
                        () -> hashes.computeIfAbsent(Masking.HASH, name -> Masking.hmacSha256(maskKey(spec))));
                builder.maskColumns(TableId.parse(parts[0]), columns(parts[1]), masking);
            }
            for (String option : renamedTables) {
                String[] parts = split(option, '=', 2, "--rename-table", "schema.table=schema.new_name");
                builder.renameTable(TableId.parse(parts[0]), TableId.parse(parts[1]));
            }
            for (String option : renamedColumns) {
                String[] tableAndRename = split(option, ':', 2, "--rename-column", "schema.table:column=new_name");
                String[] rename = split(tableAndRename[1], '=', 2, "--rename-column", "schema.table:column=new_name");
                builder.renameColumn(TableId.parse(tableAndRename[0]), rename[0], rename[1]);
            }
            return builder.build();
        } catch (IllegalArgumentException e) {
            throw new ParameterException(spec.commandLine(), e.getMessage(), e);
        }
    }

    private byte[] maskKey(CommandSpec spec) {
        String key = System.getenv(maskKeyEnv);
        if (key == null || key.isEmpty()) {
            throw new ParameterException(spec.commandLine(),
                    "Set the key of --mask hash in the environment variable " + maskKeyEnv);
        }
        return key.getBytes(StandardCharsets.UTF_8);
    }

    private static String[] split(String option, char separator, int parts, String name, String form) {
        String[] split = option.split(Pattern.quote(String.valueOf(separator)), -1);
        if (split.length != parts || Arrays.stream(split).anyMatch(String::isBlank)) {
            throw invalid(name, option, form);
        }
        return split;
    }

    private static List<String> columns(String list) {
        List<String> columns = Arrays.stream(list.split(",", -1)).map(String::strip).toList();
        if (columns.stream().anyMatch(String::isEmpty)) {
            throw new IllegalArgumentException("Empty column name in '" + list + "'");
        }
        return columns;
    }

    private static IllegalArgumentException invalid(String name, String option, String form) {
        return new IllegalArgumentException("Invalid " + name + " '" + option + "': expected " + form);
    }
}
