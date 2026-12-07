package dev.temporalwork.plugin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

public final class JsonValues {
    public static final JsonNodeFactory JSON = JsonNodeFactory.instance;

    private JsonValues() {}

    public static String requiredText(JsonNode node, String key) {
        JsonNode value = node.path(key);
        if (!value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException(key + " must be a non-empty string");
        }
        return value.textValue();
    }

    public static String text(JsonNode node, String key, String fallback) {
        return node.has(key) ? requiredText(node, key) : fallback;
    }

    public static int integer(JsonNode node, String key, int fallback, int minimum) {
        if (!node.has(key)) {
            return fallback;
        }
        JsonNode value = node.path(key);
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < minimum) {
            throw new IllegalArgumentException(key + " must be an integer >= " + minimum);
        }
        return value.intValue();
    }

    public static ObjectNode object(JsonNode value, String label) {
        if (!value.isObject()) {
            throw new IllegalArgumentException(label + " must be an object");
        }
        return (ObjectNode) value;
    }

    public static ObjectNode optionalObject(JsonNode node, String key) {
        return node.has(key) ? object(node.path(key), key) : JSON.objectNode();
    }

    public static ArrayNode array(JsonNode value, String label) {
        if (!value.isArray()) {
            throw new IllegalArgumentException(label + " must be an array");
        }
        return (ArrayNode) value;
    }

    public static ArrayNode optionalArray(JsonNode node, String key) {
        return node.has(key) ? array(node.path(key), key) : JSON.arrayNode();
    }

    public static JsonNode atPath(JsonNode root, String path) {
        JsonNode value = root;
        for (String key : path.split("\\.", -1)) {
            value = value.path(key);
            if (value.isMissingNode()) {
                return MissingNode.getInstance();
            }
        }
        return value;
    }

    /** Text beginning with ctx. denotes a context lookup. Other values are JSON literals. */
    public static JsonNode resolve(JsonNode template, ObjectNode context) {
        return resolve(template, context, null);
    }

    public static JsonNode resolve(JsonNode template, ObjectNode context, JsonNode item) {
        if (template.isTextual()) {
            String reference = template.textValue();
            if (reference.startsWith("ctx.")) {
                return requirePath(context, reference, 4);
            }
            if (item != null && reference.equals("item")) {
                return item.deepCopy();
            }
            if (item != null && reference.startsWith("item.")) {
                return requirePath(item, reference, 5);
            }
        }
        if (template.isObject()) {
            ObjectNode result = JSON.objectNode();
            template.properties().forEach(entry -> result.set(entry.getKey(), resolve(entry.getValue(), context, item)));
            return result;
        }
        if (template.isArray()) {
            ArrayNode result = JSON.arrayNode();
            template.forEach(value -> result.add(resolve(value, context, item)));
            return result;
        }
        return template.deepCopy();
    }

    private static JsonNode requirePath(JsonNode root, String reference, int prefixLength) {
        JsonNode value = atPath(root, reference.substring(prefixLength));
        if (value.isMissingNode()) {
            throw new PermanentActivityException("Missing context path " + reference);
        }
        return value.deepCopy();
    }

    public static String scalarText(JsonNode value, String label) {
        if (!value.isTextual() && !value.isNumber() && !value.isBoolean()) {
            throw new PermanentActivityException(label + " must be a string, number or boolean");
        }
        return value.asText();
    }

    public static JsonNode wrap(JsonNode value, String resultKey) {
        return resultKey == null ? value : JSON.objectNode().set(resultKey, value);
    }
}
