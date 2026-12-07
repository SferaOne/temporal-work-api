package dev.temporalwork.http;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityProvider;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.ActivityServices;
import dev.temporalwork.plugin.PermanentActivityException;
import org.pf4j.Extension;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static dev.temporalwork.plugin.JsonValues.*;

@Extension
public final class HttpActivityProvider implements ActivityProvider {
    private static final Pattern PARAMETER = Pattern.compile("\\{([a-zA-Z_][a-zA-Z_0-9]*)}");
    private static final Set<String> METHODS = Set.of("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS");
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final List<String> OPERATION_FIELDS = List.of(
            "method", "url", "path-params", "params", "headers", "data");
    private static final Set<String> RESERVED_HEADERS = Set.of(
            "connection", "content-length", "expect", "host", "upgrade");

    @Override
    public String kind() {
        return "http";
    }

    @Override
    public ActivityHandler create(ObjectNode definition, ActivityServices services) throws IOException {
        ObjectNode connection = services.connection(requiredText(definition, "connection"));
        URI base = URI.create(requiredText(connection, "base-url"));
        if (base.getHost() == null || base.getUserInfo() != null || base.getRawQuery() != null
                || base.getRawFragment() != null || !Set.of("http", "https").contains(base.getScheme())) {
            throw new IllegalArgumentException("base-url must identify an HTTP(S) connection");
        }

        ObjectNode fixedHeaders = connectionHeaders(connection, services);
        ObjectNode defaults = operationDefaults(definition);
        String requestSchema = text(definition, "request-schema", null);
        String responseSchema = text(definition, "response-schema", null);
        String itemsInputSchema = text(definition, "items-input-schema", null);
        String itemsSchema = text(definition, "items-schema", null);
        String resultSchema = text(definition, "result-schema", null);
        for (String schema : new String[]{requestSchema, responseSchema, itemsInputSchema, itemsSchema, resultSchema}) {
            if (schema != null) services.requireSchema(schema);
        }

        MultipartBody multipart = definition.has("multipart")
                ? new MultipartBody(optionalObject(definition, "multipart"), services) : null;
        ObjectNode responseFile = optionalObject(definition, "response-file");
        if (definition.has("response-file")) {
            requiredText(responseFile, "name");
            requiredText(responseFile, "content-type");
        }
        if (multipart != null && requestSchema != null) {
            throw new IllegalArgumentException("request-schema validates a JSON body");
        }

        JsonNode items = definition.get("items");
        UnaryOperator<JsonNode> itemsTransform = transform(definition, "items-transform", services);
        UnaryOperator<JsonNode> responseTransform = transform(definition, "response-transform", services);
        if (items != null && itemsTransform != null) {
            throw new IllegalArgumentException("Use items or items-transform");
        }
        if (itemsInputSchema != null && itemsTransform == null) {
            throw new IllegalArgumentException("items-input-schema requires items-transform");
        }
        if (itemsSchema != null && items == null && itemsTransform == null) {
            throw new IllegalArgumentException("items-schema requires items or items-transform");
        }
        Set<Integer> retryStatuses = new LinkedHashSet<>();
        for (JsonNode status : optionalArray(definition, "retry-statuses")) {
            if (!status.isIntegralNumber() || status.asInt() < 400 || status.asInt() >= 600) {
                throw new IllegalArgumentException("retry-statuses must contain HTTP error status codes");
            }
            retryStatuses.add(status.asInt());
        }
        Duration timeout = Duration.ofSeconds(integer(definition, "request-timeout-seconds", 10, 1));
        Duration connectTimeout = Duration.ofSeconds(integer(connection, "connect-timeout-seconds", 5, 1));
        String resultKey = text(definition, "result-key", null);
        Operation defaultOperation = defaults.has("url")
                ? operation(defaults, fixedHeaders, multipart != null, requestSchema) : null;

        HttpClient client = HttpClient.newBuilder().connectTimeout(connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER).build();

        return new ActivityHandler() {
            @Override
            public boolean acceptsRequestConfig() {
                return true;
            }

            @Override
            public JsonNode execute(ActivityRequest request) throws IOException, InterruptedException {
                Operation operation = defaultOperation;
                if (request.config() != null) {
                    ObjectNode config = defaults.deepCopy();
                    request.config().properties().forEach(entry -> {
                        if (!OPERATION_FIELDS.contains(entry.getKey())) {
                            throw new IllegalArgumentException("Unknown HTTP configuration field " + entry.getKey());
                        }
                        config.set(entry.getKey(), entry.getValue());
                    });
                    operation = operation(config, fixedHeaders, multipart != null, requestSchema);
                }
                if (operation == null) {
                    throw new IllegalArgumentException("url is required in the HTTP Activity config or catalog");
                }
                JsonNode result;
                if (items != null || itemsTransform != null) {
                    ObjectNode context = request.context();
                    if (itemsInputSchema != null) services.validate(itemsInputSchema, context);
                    JsonNode values = itemsTransform != null ? itemsTransform.apply(context) : resolve(items, context);
                    if (itemsSchema != null) services.validate(itemsSchema, values);
                    ArrayNode results = JSON.arrayNode();
                    for (JsonNode item : array(values, "HTTP items")) {
                        results.add(send(operation, request, item));
                    }
                    result = results;
                } else {
                    result = send(operation, request, null);
                }
                if (resultSchema != null) services.validate(resultSchema, result);
                return wrap(result, resultKey);
            }

            private JsonNode send(Operation operation, ActivityRequest request, JsonNode item)
                    throws IOException, InterruptedException {
                ObjectNode context = request.context();
                URI uri = base.resolve(expandPath(operation.url(), operation.pathParams(), context, item)
                        + queryString(operation.params(), context, item));
                HttpRequest.Builder builder = HttpRequest.newBuilder(uri).timeout(timeout);
                fixedHeaders.properties().forEach(entry -> builder.header(entry.getKey(), entry.getValue().asText()));
                operation.headers().properties().forEach(entry ->
                        builder.header(entry.getKey(), scalarText(resolve(entry.getValue(), context, item), entry.getKey())));

                HttpRequest.BodyPublisher publisher = HttpRequest.BodyPublishers.noBody();
                if (multipart != null) {
                    String boundary = MultipartBody.newBoundary();
                    builder.header("Content-Type", "multipart/form-data; boundary=" + boundary);
                    publisher = multipart.publisher(request, item, boundary);
                } else if (!operation.data().isMissingNode()) {
                    JsonNode payload = resolve(operation.data(), context, item);
                    if (requestSchema != null) {
                        services.validate(requestSchema, payload);
                    }
                    if (!hasHeader(operation.headers(), "Content-Type") && !hasHeader(fixedHeaders, "Content-Type")) {
                        builder.header("Content-Type", "application/json");
                    }
                    publisher = HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(payload));
                }
                HttpResponse<byte[]> response = client.send(builder.method(operation.method(), publisher).build(),
                        HttpResponse.BodyHandlers.ofByteArray());
                int status = response.statusCode();
                if (status == 408 || status == 429 || status >= 500 || retryStatuses.contains(status)) {
                    throw new IOException("HTTP response status " + status);
                }
                if (status < 200 || status >= 300) {
                    throw new PermanentActivityException("HTTP response status " + status);
                }

                JsonNode result;
                if (definition.has("response-file")) {
                    String name = scalarText(resolve(responseFile.get("name"), context, item), "response-file.name")
                            + responseFile.path("extension").asText("");
                    String contentType = requiredText(responseFile, "content-type");
                    result = services.saveArtifact(request, name, contentType, response.body());
                } else {
                    try {
                        String json = new String(response.body(), StandardCharsets.UTF_8);
                        result = json.isBlank() ? JSON.nullNode() : MAPPER.readTree(json);
                    } catch (JsonProcessingException error) {
                        throw new PermanentActivityException("HTTP response is not valid JSON", error);
                    }
                }
                if (responseSchema != null) {
                    services.validate(responseSchema, result);
                }
                if (responseTransform == null) {
                    return result;
                }
                ObjectNode input = JSON.objectNode();
                input.set("ctx", context);
                input.set("item", item);
                input.set("response", result);
                return responseTransform.apply(input);
            }

            @Override
            public void close() {
                client.close();
            }
        };
    }

    private static UnaryOperator<JsonNode> transform(ObjectNode definition, String key, ActivityServices services)
            throws IOException {
        return definition.has(key) ? services.transform(requiredText(definition, key)) : null;
    }

    private static ObjectNode connectionHeaders(ObjectNode connection, ActivityServices services) {
        ObjectNode headers = JSON.objectNode();
        if (connection.has("bearer-token-env")) {
            headers.put("Authorization", "Bearer " + services.environmentVariable(requiredText(connection, "bearer-token-env")));
        }
        if (connection.has("api-key-env")) {
            headers.put("X-API-Key", services.environmentVariable(requiredText(connection, "api-key-env")));
        }
        optionalObject(connection, "headers").properties().forEach(entry -> {
            checkHeader(entry.getKey(), headers);
            headers.put(entry.getKey(), scalarText(entry.getValue(), entry.getKey()));
        });
        ObjectNode variables = optionalObject(connection, "headers-env");
        variables.fieldNames().forEachRemaining(name -> {
            checkHeader(name, headers);
            headers.put(name, services.environmentVariable(requiredText(variables, name)));
        });
        return headers;
    }

    private static boolean hasHeader(ObjectNode headers, String name) {
        return headers.properties().stream().anyMatch(entry -> entry.getKey().equalsIgnoreCase(name));
    }

    private static void checkHeader(String name, ObjectNode fixedHeaders) {
        if (RESERVED_HEADERS.contains(name.toLowerCase(Locale.ROOT)) || hasHeader(fixedHeaders, name)) {
            throw new IllegalArgumentException("HTTP header is managed by the connection or client: " + name);
        }
    }

    private static ObjectNode operationDefaults(ObjectNode definition) {
        ObjectNode config = JSON.objectNode();
        for (String field : OPERATION_FIELDS) {
            if (definition.has(field)) {
                config.set(field, definition.get(field));
            }
        }
        copyLegacyField(definition, config, "path", "url");
        copyLegacyField(definition, config, "query", "params");
        copyLegacyField(definition, config, "body", "data");
        return config;
    }

    private static void copyLegacyField(ObjectNode definition, ObjectNode config, String legacy, String canonical) {
        if (definition.has(legacy)) {
            if (config.has(canonical)) {
                throw new IllegalArgumentException("Use either " + canonical + " or " + legacy);
            }
            config.set(canonical, definition.get(legacy));
        }
    }

    private static Operation operation(ObjectNode config, ObjectNode fixedHeaders, boolean multipart, String requestSchema) {
        String method = text(config, "method", "GET").toUpperCase(Locale.ROOT);
        if (!METHODS.contains(method)) {
            throw new IllegalArgumentException("Unsupported HTTP method " + method);
        }
        String url = requiredText(config, "url");
        if (!url.startsWith("/") || url.startsWith("//") || url.contains("?") || url.contains("#")) {
            throw new IllegalArgumentException("HTTP url must begin with / and exclude authority, query and fragment");
        }
        ObjectNode pathParams = optionalObject(config, "path-params");
        validatePath(url, pathParams);
        ObjectNode headers = optionalObject(config, "headers");
        headers.fieldNames().forEachRemaining(name -> checkHeader(name, fixedHeaders));
        JsonNode data = config.path("data");
        if (requestSchema != null && data.isMissingNode()) {
            throw new IllegalArgumentException("request-schema requires data");
        }
        if (multipart && (!data.isMissingNode() || hasHeader(headers, "Content-Type")
                || hasHeader(fixedHeaders, "Content-Type"))) {
            throw new IllegalArgumentException("multipart supplies its body and Content-Type");
        }
        return new Operation(method, url, pathParams, optionalObject(config, "params"), headers, data);
    }

    private record Operation(String method, String url, ObjectNode pathParams, ObjectNode params,
                             ObjectNode headers, JsonNode data) {}

    private static void validatePath(String path, ObjectNode params) {
        Matcher matcher = PARAMETER.matcher(path);
        while (matcher.find()) {
            if (!params.has(matcher.group(1))) {
                throw new IllegalArgumentException("Missing HTTP path parameter " + matcher.group(1));
            }
        }
        URI.create(PARAMETER.matcher(path).replaceAll("param"));
    }

    private static String expandPath(String path, ObjectNode params, ObjectNode context, JsonNode item) {
        return PARAMETER.matcher(path).replaceAll(match -> Matcher.quoteReplacement(
                encode(scalarText(resolve(params.get(match.group(1)), context, item), match.group(1)))));
    }

    private static String queryString(ObjectNode query, ObjectNode context, JsonNode item) {
        StringJoiner values = new StringJoiner("&", "?", "").setEmptyValue("");
        query.properties().forEach(entry -> {
            JsonNode resolved = resolve(entry.getValue(), context, item);
            if (resolved.isArray()) {
                resolved.forEach(value -> values.add(encode(entry.getKey()) + "="
                        + encode(scalarText(value, entry.getKey()))));
            } else if (!resolved.isNull()) {
                values.add(encode(entry.getKey()) + "=" + encode(scalarText(resolved, entry.getKey())));
            }
        });
        return values.toString();
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
