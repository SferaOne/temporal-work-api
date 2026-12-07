package dev.temporalwork.shared;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static dev.temporalwork.plugin.JsonValues.*;

public final class DslExpressions {
    private static final Pattern VARIABLE = Pattern.compile("\\{\\{\\s*ctx\\.([\\w.]+)\\s*}}");
    private static final Pattern DURATION = Pattern.compile("(\\d+)([ymwdhns])");
    private static final ObjectReader COLLECTIONS = Documents.JSON.readerFor(JsonNode.class)
            .with(JsonReadFeature.ALLOW_SINGLE_QUOTES.mappedFeature());
    private static final List<String> COMPARISONS = List.of("==", "!=", ">=", "<=", ">", "<");

    private DslExpressions() {}

    public static JsonNode evaluate(String expression, ObjectNode context) {
        Matcher reference = VARIABLE.matcher(expression.strip());
        if (reference.matches()) {
            JsonNode value = atPath(context, reference.group(1));
            return value.isMissingNode() ? JSON.nullNode() : value;
        }
        String expanded = VARIABLE.matcher(expression).replaceAll(match -> {
            JsonNode value = atPath(context, match.group(1));
            return Matcher.quoteReplacement(value.isMissingNode() ? "null" : value.toString());
        });
        return evaluateExpanded(expanded.strip(), context);
    }

    private static JsonNode evaluateExpanded(String expression, ObjectNode context) {
        JsonNode literal = literal(expression);
        if (literal != null) {
            return literal;
        }
        if (expression.startsWith("(") && expression.endsWith(")")
                && enclosed(expression)) {
            return evaluateExpanded(expression.substring(1, expression.length() - 1).strip(), context);
        }

        for (String operator : COMPARISONS) {
            int at = operatorAt(expression, operator, true);
            if (at >= 0) {
                JsonNode left = evaluateExpanded(expression.substring(0, at).strip(), context);
                JsonNode right = evaluateExpanded(expression.substring(at + operator.length()).strip(), context);
                return JSON.booleanNode(compare(left, right, operator));
            }
        }

        for (String operator : List.of(" or ", " and ")) {
            int at = operatorAt(expression, operator, false);
            if (at >= 0) {
                JsonNode left = evaluateExpanded(expression.substring(0, at).strip(), context);
                boolean and = operator.equals(" and ");
                if (truth(left) != and) {
                    return JSON.booleanNode(!and);
                }
                return evaluateExpanded(expression.substring(at + operator.length()).strip(), context);
            }
        }
        if (expression.startsWith("not ")) {
            return JSON.booleanNode(!truth(evaluateExpanded(expression.substring(4).strip(), context)));
        }
        int in = operatorAt(expression, " in ", false);
        if (in >= 0) {
            JsonNode item = evaluateExpanded(expression.substring(0, in).strip(), context);
            JsonNode collection = evaluateExpanded(expression.substring(in + 4).strip(), context);
            return JSON.booleanNode(contains(collection, item));
        }
        if (expression.startsWith("ctx.")) {
            JsonNode result = atPath(context, expression.substring(4));
            return result.isMissingNode() ? JSON.nullNode() : result;
        }
        throw new IllegalArgumentException("Cannot evaluate DSL expression: " + expression);
    }

    private static JsonNode literal(String expression) {
        if (expression.equalsIgnoreCase("true") || expression.equalsIgnoreCase("false")) {
            return JSON.booleanNode(Boolean.parseBoolean(expression));
        }
        if (expression.equalsIgnoreCase("null") || expression.equalsIgnoreCase("none")) {
            return JSON.nullNode();
        }
        if ((expression.startsWith("[") && expression.endsWith("]"))
                || (expression.startsWith("{") && expression.endsWith("}"))) {
            try {
                return COLLECTIONS.readValue(expression);
            } catch (JsonProcessingException ignored) {
                // Continue parsing expressions with operators.
            }
        }
        if (expression.length() >= 2 && expression.charAt(0) == '"' && expression.endsWith("\"")) {
            try {
                JsonNode value = Documents.JSON.readTree(expression);
                if (value.isTextual()) {
                    return value;
                }
            } catch (JsonProcessingException ignored) {
                // A leading quote can also be the beginning of a larger expression.
            }
        }
        if (expression.length() >= 2 && expression.charAt(0) == '\'' && expression.endsWith("'")
                && expression.indexOf('\'', 1) == expression.length() - 1) {
            return JSON.textNode(expression.substring(1, expression.length() - 1));
        }
        try {
            if (expression.matches("[+-]?\\d+")) {
                return JSON.numberNode(new BigInteger(expression));
            }
            if (expression.matches("[+-]?(?:\\d+(?:\\.\\d*)?|\\.\\d+)(?:[eE][+-]?\\d+)?")) {
                return JSON.numberNode(new BigDecimal(expression));
            }
        } catch (NumberFormatException ignored) {
            // The parser reports an invalid expression below.
        }
        return null;
    }

    private static boolean enclosed(String expression) {
        int depth = 0;
        char quote = 0;
        for (int index = 0; index < expression.length(); index++) {
            char character = expression.charAt(index);
            if (quote != 0) {
                if (character == '\\') {
                    index++;
                } else if (character == quote) {
                    quote = 0;
                }
            } else if (character == '\'' || character == '"') {
                quote = character;
            } else if (character == '(') {
                depth++;
            } else if (character == ')' && --depth == 0) {
                return index == expression.length() - 1;
            }
        }
        return false;
    }

    private static int operatorAt(String expression, String operator, boolean unique) {
        int depth = 0;
        char quote = 0;
        int found = -1;
        for (int index = 0; index < expression.length(); index++) {
            char character = expression.charAt(index);
            if (quote != 0) {
                if (character == '\\') {
                    index++;
                } else if (character == quote) {
                    quote = 0;
                }
            } else if (character == '\'' || character == '"') {
                quote = character;
            } else if (character == '(') {
                depth++;
            } else if (character == ')') {
                depth--;
            } else if (depth == 0 && expression.startsWith(operator, index)) {
                if (!unique) {
                    return index;
                }
                if (found >= 0) {
                    return -1;
                }
                found = index;
                index += operator.length() - 1;
            }
        }
        return found;
    }

    private static boolean compare(JsonNode left, JsonNode right, String operator) {
        if (operator.equals("==") || operator.equals("!=")) {
            return equal(left, right) == operator.equals("==");
        }
        int compared;
        if (numeric(left) && numeric(right)) {
            compared = number(left).compareTo(number(right));
        } else if (left.isTextual() && right.isTextual()) {
            compared = left.textValue().compareTo(right.textValue());
        } else {
            throw new IllegalArgumentException("DSL ordering requires two numbers or two strings");
        }
        return switch (operator) {
            case ">=" -> compared >= 0;
            case "<=" -> compared <= 0;
            case ">" -> compared > 0;
            case "<" -> compared < 0;
            default -> throw new IllegalArgumentException("Unknown comparison: " + operator);
        };
    }

    private static boolean numeric(JsonNode value) {
        return value.isNumber() || value.isBoolean();
    }

    private static BigDecimal number(JsonNode value) {
        return value.isBoolean() ? BigDecimal.valueOf(value.booleanValue() ? 1 : 0) : value.decimalValue();
    }

    private static boolean equal(JsonNode left, JsonNode right) {
        return numeric(left) && numeric(right) ? number(left).compareTo(number(right)) == 0 : left.equals(right);
    }

    private static boolean contains(JsonNode collection, JsonNode item) {
        if (collection.isArray()) {
            for (JsonNode value : collection) {
                if (equal(value, item)) {
                    return true;
                }
            }
            return false;
        }
        if (collection.isObject() && item.isTextual()) {
            return collection.has(item.textValue());
        }
        if (collection.isTextual() && item.isTextual()) {
            return collection.textValue().contains(item.textValue());
        }
        throw new IllegalArgumentException("DSL membership requires an array, object or string");
    }

    public static boolean truth(JsonNode value) {
        if (value.isNull() || value.isMissingNode()) {
            return false;
        }
        if (value.isBoolean()) {
            return value.booleanValue();
        }
        if (value.isNumber()) {
            return value.decimalValue().signum() != 0;
        }
        if (value.isTextual()) {
            return !value.textValue().isEmpty();
        }
        return !value.isEmpty();
    }

    public static String display(JsonNode value) {
        if (value.isNull() || value.isMissingNode()) {
            return "None";
        }
        if (value.isBoolean()) {
            return value.booleanValue() ? "True" : "False";
        }
        return value.isValueNode() ? value.asText() : value.toString();
    }

    public static Duration duration(String encoded) {
        Matcher matcher = DURATION.matcher(encoded);
        int next = 0;
        long seconds = 0;
        try {
            while (matcher.find()) {
                if (matcher.start() != next) {
                    throw new IllegalArgumentException("Invalid wait duration " + encoded);
                }
                long unit = switch (matcher.group(2)) {
                    case "y" -> 365 * 86_400L;
                    case "m" -> 30 * 86_400L;
                    case "w" -> 7 * 86_400L;
                    case "d" -> 86_400L;
                    case "h" -> 3_600L;
                    case "n" -> 60L;
                    default -> 1L;
                };
                seconds = Math.addExact(seconds, Math.multiplyExact(Long.parseLong(matcher.group(1)), unit));
                next = matcher.end();
            }
        } catch (ArithmeticException | NumberFormatException failure) {
            throw new IllegalArgumentException("Invalid wait duration " + encoded, failure);
        }
        if (next == 0 || next != encoded.length()) {
            throw new IllegalArgumentException("Invalid wait duration " + encoded);
        }
        return Duration.ofSeconds(seconds);
    }
}
