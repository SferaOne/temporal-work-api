package dev.temporalwork.remap;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityProvider;
import dev.temporalwork.plugin.ActivityServices;
import dev.temporalwork.plugin.PermanentActivityException;
import org.pf4j.Extension;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static dev.temporalwork.plugin.JsonValues.*;

@Extension
public final class RemapActivityProvider implements ActivityProvider {
    private static final Set<String> CONVERSIONS = Set.of("string", "integer", "number", "boolean");

    @Override
    public String kind() {
        return "remap";
    }

    @Override
    public ActivityHandler create(ObjectNode definition, ActivityServices services) throws IOException {
        if (definition.has("transform-file")) {
            return transformed(definition, services);
        }

        String sourceSchema = requiredText(definition, "source-schema");
        String targetSchema = requiredText(definition, "target-schema");
        services.requireSchema(sourceSchema);
        services.requireSchema(targetSchema);

        String resultKey = text(definition, "result-key", null);
        JsonNode input = JSON.textNode(text(definition, "input", "ctx.data"));
        ObjectNode definitions = object(definition.path("fields"), "fields");
        List<Field> fields = definitions.properties().stream()
                .map(entry -> Field.parse(entry.getKey(), entry.getValue())).toList();
        validateTargets(fields);

        return request -> {
            JsonNode source = resolve(input, request.context());
            services.validate(sourceSchema, source);
            ObjectNode result = JSON.objectNode();
            for (Field field : fields) {
                JsonNode value = source.at(field.source());
                if (value.isMissingNode()) {
                    value = field.fallback();
                }
                if (value.isMissingNode()) {
                    if (field.required()) {
                        throw new PermanentActivityException("Missing remap source " + field.source());
                    }
                    continue;
                }
                JsonNode mapped = convert(value, field.conversion(), field.source());
                put(result, field.target(), mapped.deepCopy());
            }
            services.validate(targetSchema, result);
            return wrap(result, resultKey);
        };
    }

    private static ActivityHandler transformed(ObjectNode definition, ActivityServices services) throws IOException {
        if (definition.has("fields")) {
            throw new IllegalArgumentException("Use transform-file or fields");
        }
        String sourceSchema = requiredText(definition, "source-schema");
        String targetSchema = requiredText(definition, "target-schema");
        services.requireSchema(sourceSchema);
        services.requireSchema(targetSchema);
        var transform = services.transform(requiredText(definition, "transform-file"));
        String resultKey = text(definition, "result-key", null);
        JsonNode input = definition.get("input");
        return request -> {
            JsonNode source = input == null ? request.context() : resolve(input, request.context());
            services.validate(sourceSchema, source);
            JsonNode result = transform.apply(source);
            services.validate(targetSchema, result);
            return wrap(result, resultKey);
        };
    }

    private static void validateTargets(List<Field> fields) {
        for (Field field : fields) {
            for (Field other : fields) {
                if (field == other || field.target().size() >= other.target().size()) {
                    continue;
                }
                if (other.target().subList(0, field.target().size()).equals(field.target())) {
                    throw new IllegalArgumentException("Overlapping remap targets " + field.target() + " and " + other.target());
                }
            }
        }
    }

    private static void put(ObjectNode result, List<String> path, JsonNode value) {
        ObjectNode current = result;
        for (int index = 0; index < path.size() - 1; index++) {
            String key = path.get(index);
            if (!current.has(key)) {
                current = current.putObject(key);
            } else {
                current = object(current.get(key), key);
            }
        }
        current.set(path.getLast(), value);
    }

    private static JsonNode convert(JsonNode value, String conversion, JsonPointer source) {
        if (conversion == null || value.isNull()) {
            return value;
        }
        String text = scalarText(value, source.toString());
        try {
            return switch (conversion) {
                case "string" -> JSON.textNode(text);
                case "integer" -> JSON.numberNode(new BigDecimal(text).toBigIntegerExact());
                case "number" -> JSON.numberNode(new BigDecimal(text));
                case "boolean" -> {
                    if (!text.equalsIgnoreCase("true") && !text.equalsIgnoreCase("false")) {
                        throw new IllegalArgumentException("Expected true or false");
                    }
                    yield JSON.booleanNode(Boolean.parseBoolean(text));
                }
                default -> throw new IllegalStateException("Unvalidated conversion " + conversion);
            };
        } catch (ArithmeticException | IllegalArgumentException failure) {
            throw new PermanentActivityException("Cannot convert " + source + " to " + conversion, failure);
        }
    }

    private record Field(List<String> target, JsonPointer source, JsonNode fallback,
                         String conversion, boolean required) {
        static Field parse(String target, JsonNode definition) {
            JsonPointer pointer = JsonPointer.compile(target);
            List<String> segments = new ArrayList<>();
            for (JsonPointer part = pointer; !part.matches(); part = part.tail()) {
                segments.add(part.getMatchingProperty());
            }
            if (segments.isEmpty()) {
                throw new IllegalArgumentException("Remap target must be a JSON Pointer to a field");
            }

            if (definition.isTextual()) {
                return new Field(List.copyOf(segments), JsonPointer.compile(definition.textValue()),
                        JSON.missingNode(), null, false);
            }
            ObjectNode config = object(definition, "definition for " + target);
            String source = requiredText(config, "from");
            String conversion = text(config, "as", null);
            if (conversion != null && !CONVERSIONS.contains(conversion)) {
                throw new IllegalArgumentException("Unknown remap conversion " + conversion);
            }
            JsonNode required = config.path("required");
            if (!required.isMissingNode() && !required.isBoolean()) {
                throw new IllegalArgumentException(target + " required must be a boolean");
            }
            return new Field(List.copyOf(segments), JsonPointer.compile(source),
                    config.path("default").deepCopy(), conversion, required.asBoolean());
        }
    }
}
