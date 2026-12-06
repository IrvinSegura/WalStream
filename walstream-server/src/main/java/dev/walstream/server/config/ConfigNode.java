package dev.walstream.server.config;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import tools.jackson.databind.JsonNode;

/**
 * One mapping of the YAML configuration, read key by key. Every error names the path of the value
 * ({@code sinks[1].retry.maxAttempts}), and {@link #allowOnly} rejects keys nothing reads, so a
 * misspelled option fails instead of being silently ignored.
 */
final class ConfigNode {

    private final JsonNode node;
    private final String path;

    private ConfigNode(JsonNode node, String path) {
        this.node = node;
        this.path = path;
    }

    /** The document's root, which must be a mapping. */
    static ConfigNode root(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new ConfigException("the configuration must be a YAML mapping, such as `source: ...`");
        }
        return new ConfigNode(node, "");
    }

    /** Fails if this mapping has a key other than {@code keys}. */
    ConfigNode allowOnly(String... keys) {
        return allowOnly(Map.of(), keys);
    }

    /**
     * Like {@link #allowOnly(String...)}, and for a key of an earlier version, says what replaced it.
     *
     * @param replaced what to say, by the key it replaced
     */
    ConfigNode allowOnly(Map<String, String> replaced, String... keys) {
        Set<String> allowed = Set.of(keys);
        for (Map.Entry<String, JsonNode> property : node.properties()) {
            String hint = replaced.get(property.getKey());
            if (hint != null && !allowed.contains(property.getKey())) {
                throw error(property.getKey(), hint);
            }
            if (!allowed.contains(property.getKey())) {
                throw error(property.getKey(), "unknown key; expected one of " + new TreeSet<>(allowed));
            }
        }
        return this;
    }

    /** The mapping under {@code key}, which must be there. */
    ConfigNode mapping(String key) {
        return optionalMapping(key).orElseThrow(() -> error(key, "missing"));
    }

    /** The mapping under {@code key}, if there is one. */
    Optional<ConfigNode> optionalMapping(String key) {
        return present(key).map(value -> {
            if (!value.isObject()) {
                throw error(key, "must be a mapping");
            }
            return new ConfigNode(value, pathOf(key));
        });
    }

    /** The mappings listed under {@code key}; none if it is not there. */
    List<ConfigNode> mappings(String key) {
        List<ConfigNode> list = new ArrayList<>();
        Optional<JsonNode> value = present(key);
        if (value.isEmpty()) {
            return list;
        }
        if (!value.get().isArray()) {
            throw error(key, "must be a list");
        }
        int index = 0;
        for (JsonNode item : value.get()) {
            String itemPath = pathOf(key) + "[" + index++ + "]";
            if (!item.isObject()) {
                throw new ConfigException(itemPath + ": must be a mapping");
            }
            list.add(new ConfigNode(item, itemPath));
        }
        return list;
    }

    /** The strings listed under {@code key}, which must be there and not empty. */
    List<String> strings(String key) {
        JsonNode value = present(key).orElseThrow(() -> error(key, "missing"));
        if (!value.isArray() || value.isEmpty()) {
            throw error(key, "must be a list with at least one item, such as [a, b]");
        }
        List<String> list = new ArrayList<>();
        for (JsonNode item : value) {
            if (!item.isString() || item.asString().isBlank()) {
                throw error(key, "every item must be a non-blank string");
            }
            list.add(item.asString());
        }
        return list;
    }

    /** The strings listed under {@code key}; none if it is not there. */
    List<String> optionalStrings(String key) {
        return present(key).isPresent() ? strings(key) : List.of();
    }

    /** The non-blank string under {@code key}, which must be there. */
    String string(String key) {
        return optionalString(key).orElseThrow(() -> error(key, "missing"));
    }

    /** The non-blank string under {@code key}, if there is one. */
    Optional<String> optionalString(String key) {
        return present(key).map(value -> {
            if (!value.isString() || value.asString().isBlank()) {
                throw error(key, "must be a non-blank string");
            }
            return value.asString();
        });
    }

    /** The string under {@code key}, or {@code otherwise}. */
    String string(String key, String otherwise) {
        return optionalString(key).orElse(otherwise);
    }

    /** The whole number under {@code key}, between {@code min} and {@code max}, or {@code otherwise}. */
    long number(String key, long otherwise, long min, long max) {
        Optional<JsonNode> value = present(key);
        if (value.isEmpty()) {
            return otherwise;
        }
        if (!value.get().isIntegralNumber() || !value.get().canConvertToLong()) {
            throw error(key, "must be a whole number");
        }
        long number = value.get().longValue();
        if (number < min || number > max) {
            throw error(key, "must be between " + min + " and " + max + ", got " + number);
        }
        return number;
    }

    /** {@link #number} as an int. */
    int integer(String key, int otherwise, int min, int max) {
        return (int) number(key, otherwise, min, max);
    }

    /** The boolean under {@code key}, or {@code otherwise}. */
    boolean bool(String key, boolean otherwise) {
        Optional<JsonNode> value = present(key);
        if (value.isEmpty()) {
            return otherwise;
        }
        if (!value.get().isBoolean()) {
            throw error(key, "must be true or false");
        }
        return value.get().booleanValue();
    }

    /** The duration under {@code key}, such as {@code 30s}, or {@code otherwise}. */
    Duration duration(String key, Duration otherwise) {
        return optionalString(key).map(text -> {
            try {
                return Durations.parse(text);
            } catch (IllegalArgumentException e) {
                throw error(key, e.getMessage());
            }
        }).orElse(otherwise);
    }

    /** An error about the value under {@code key}. */
    ConfigException error(String key, String problem) {
        return new ConfigException(pathOf(key) + ": " + problem);
    }

    /** An error about this mapping as a whole. */
    ConfigException error(String problem) {
        return new ConfigException((path.isEmpty() ? "configuration" : path) + ": " + problem);
    }

    // A key with nothing after it (an explicit null) counts as missing.
    private Optional<JsonNode> present(String key) {
        JsonNode value = node.get(key);
        return value == null || value.isNull() || value.isMissingNode() ? Optional.empty() : Optional.of(value);
    }

    private String pathOf(String key) {
        return path.isEmpty() ? key : path + "." + key;
    }
}
