package dev.walstream.sinks;

import dev.walstream.core.event.ChangeEvent;
import dev.walstream.core.schema.TableId;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.IntPredicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A destination name made from a template with {@code {db}}, {@code {schema}} and {@code {table}}
 * placeholders, such as a Kafka topic or a Redis stream key.
 *
 * <p>The names filled in keep the bytes of their UTF-8 form that the destination allows, and write
 * every other byte as an escape character and two hex digits. The escape character itself is
 * never kept, so two tables never share a name by accident.
 *
 * <p>Thread-safe: each table's name is filled in once and remembered.
 */
public final class NameTemplate {

    private static final Pattern PLACEHOLDER = Pattern.compile("\\{(db|schema|table)}");

    private final String template;
    private final IntPredicate kept;
    private final char escape;
    private final Map<Source, String> names = new ConcurrentHashMap<>();

    private record Source(String database, TableId table) {}

    /**
     * @param template the name, with placeholders
     * @param kept the bytes (0 to 255) of a filled-in name that are written as they are; must
     *     not accept {@code escape}
     * @param escape the character written before the two hex digits of every other byte
     */
    public NameTemplate(String template, IntPredicate kept, char escape) {
        this.template = Objects.requireNonNull(template, "template");
        this.kept = Objects.requireNonNull(kept, "kept");
        if (kept.test(escape)) {
            throw new IllegalArgumentException("The escape character '" + escape + "' must not be kept");
        }
        this.escape = escape;
    }

    /** The template, as given. */
    public String template() {
        return template;
    }

    /** The name of {@code event}'s table: the template with its placeholders filled. */
    public String fill(ChangeEvent event) {
        return names.computeIfAbsent(new Source(event.source().database(), event.source().table()), this::fill);
    }

    /** The template with every placeholder replaced by {@code value}, as it is; to validate it. */
    public String withEveryPlaceholderAs(String value) {
        return PLACEHOLDER.matcher(template).replaceAll(Matcher.quoteReplacement(value));
    }

    // In one pass, so a name that contains a placeholder is not filled in again.
    private String fill(Source source) {
        return PLACEHOLDER.matcher(template).replaceAll(placeholder -> Matcher.quoteReplacement(encode(
                switch (placeholder.group(1)) {
                    case "db" -> source.database();
                    case "schema" -> source.table().schema();
                    default -> source.table().name();
                })));
    }

    private String encode(String name) {
        StringBuilder encoded = new StringBuilder(name.length());
        for (byte b : name.getBytes(StandardCharsets.UTF_8)) {
            int unsigned = b & 0xFF;
            if (kept.test(unsigned)) {
                encoded.append((char) unsigned);
            } else {
                encoded.append(escape).append("%02X".formatted(unsigned));
            }
        }
        return encoded.toString();
    }

    /** Whether {@code b} is an ASCII letter or digit, or {@code _}: kept by every destination. */
    public static boolean isWordCharacter(int b) {
        return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_';
    }
}
