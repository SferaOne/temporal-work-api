package dev.temporalwork.worker;

import dev.temporalwork.shared.Documents;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.schibsted.spt.data.jslt.Expression;
import com.schibsted.spt.data.jslt.JsltException;
import com.schibsted.spt.data.jslt.Parser;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.ActivityServices;
import dev.temporalwork.plugin.PermanentActivityException;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Files;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.UnaryOperator;

import static dev.temporalwork.plugin.JsonValues.object;

final class ReleaseServices implements ActivityServices {
    private final Release release;
    private final FileArtifactStore artifacts;
    private final JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
    private final ConcurrentMap<String, JsonSchema> compiled = new ConcurrentHashMap<>();

    private final boolean validationOnly;

    ReleaseServices(Release release) {
        this(release, false);
    }

    ReleaseServices(Release release, boolean validationOnly) {
        this.release = release;
        this.validationOnly = validationOnly;
        String configured = System.getenv("TEMPORAL_ARTIFACT_DIR");
        artifacts = new FileArtifactStore(configured == null || configured.isBlank()
                ? release.directory().resolve("artifacts") : Path.of(configured));
    }

    @Override
    public ObjectNode connection(String name) {
        return object(release.connections().path(name), "connections." + name).deepCopy();
    }

    @Override
    public String environmentVariable(String name) {
        if (!name.matches("[A-Za-z_][A-Za-z0-9_]*")) {
            throw new IllegalArgumentException("Invalid environment variable reference");
        }
        if (validationOnly) return "validation@example.invalid";
        String value = System.getenv(name);
        if (value != null && !value.isBlank()) return value;
        String directory = System.getenv("WORKER_SECRETS_DIR");
        if (directory != null && !directory.isBlank()) {
            return readSecret(name, directory).stripTrailing();
        }
        throw new IllegalArgumentException("Missing environment variable or secret file " + name);
    }

    @Override
    public ObjectNode credentials(String account) {
        if (!account.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,79}")) {
            throw new IllegalArgumentException("Invalid SMTP account reference");
        }
        if (validationOnly) {
            return dev.temporalwork.plugin.JsonValues.JSON.objectNode()
                    .put("username", "validation@example.invalid").put("password", "validation");
        }
        try {
            var entry = object(Documents.JSON.readTree(readSecret(account + ".json", System.getenv("WORKER_SECRETS_DIR"))),
                    "SMTP account " + account);
            dev.temporalwork.plugin.JsonValues.requiredText(entry, "username");
            dev.temporalwork.plugin.JsonValues.requiredText(entry, "password");
            return entry;
        } catch (IOException | IllegalArgumentException failure) {
            throw new IllegalArgumentException("Missing or invalid credentials for SMTP account " + account);
        }
    }

    private static String readSecret(String name, String directory) {
        if (directory == null || directory.isBlank()) {
            throw new IllegalArgumentException("Set WORKER_SECRETS_DIR for secret " + name);
        }
        try {
            Path root = Path.of(directory).toRealPath();
            Path file = root.resolve(name).toRealPath();
            if (!file.startsWith(root) || !Files.isRegularFile(file)) throw new IOException("Invalid secret file");
            try (var input = Files.newInputStream(file)) {
                byte[] contents = input.readNBytes(65537);
                if (contents.length > 65536) throw new IOException("Secret file is too large");
                String value = new String(contents, StandardCharsets.UTF_8);
                if (value.isBlank()) throw new IOException("Empty secret file");
                return value;
            }
        } catch (IOException failure) {
            throw new IllegalArgumentException("Missing or invalid secret file " + name);
        }
    }

    @Override
    public byte[] resource(String relativePath) throws IOException {
        return Files.readAllBytes(Documents.releaseFile(release.directory(), relativePath));
    }

    @Override
    public UnaryOperator<JsonNode> transform(String relativePath) throws IOException {
        Expression expression = new Parser(new StringReader(new String(resource(relativePath), StandardCharsets.UTF_8)))
                .withResourceResolver(path -> {
                    try {
                        return new StringReader(new String(resource(path), StandardCharsets.UTF_8));
                    } catch (IOException error) {
                        throw new UncheckedIOException(error);
                    }
                })
                .withObjectFilter("true")
                .compile();
        return input -> {
            try {
                return expression.apply(input);
            } catch (JsltException error) {
                throw new PermanentActivityException("Failed JSON transform " + relativePath + ": "
                        + error.getMessage(), error);
            }
        };
    }

    @Override
    public ObjectNode saveArtifact(ActivityRequest request, String fileName, String contentType, byte[] contents)
            throws IOException {
        return artifacts.store(request.runId(), fileName, contentType, contents);
    }

    @Override
    public byte[] readArtifact(ActivityRequest request, JsonNode artifact) throws IOException {
        return artifacts.read(request.runId(), artifact);
    }

    @Override
    public void requireSchema(String reference) {
        schema(reference);
    }

    @Override
    public void validate(String reference, JsonNode value) {
        Set<ValidationMessage> errors = schema(reference).validate(value);
        if (!errors.isEmpty()) {
            String messages = errors.stream().map(ValidationMessage::getMessage).sorted().limit(5)
                    .reduce((left, right) -> left + "; " + right).orElse("");
            throw new PermanentActivityException("Schema " + reference + ": " + messages);
        }
    }

    void validateConfiguration(String reference, ObjectNode definition) {
        var specification = release.configurationSchemas().path(reference);
        if (specification.isMissingNode()) return;
        checkReferences(specification);
        var errors = factory.getSchema(specification).validate(definition);
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("Invalid operation " + reference + ": " + errors.stream()
                    .map(ValidationMessage::getMessage).sorted().limit(5).toList());
        }
    }

    private JsonSchema schema(String reference) {
        return compiled.computeIfAbsent(reference, name -> {
            JsonNode definition = release.schemas().path(name);
            if (!definition.isObject() && !definition.isBoolean()) {
                throw new IllegalArgumentException("Unknown JSON Schema " + name);
            }
            checkReferences(definition);
            return factory.getSchema(definition);
        });
    }

    private static void checkReferences(JsonNode node) {
        if (node.isObject()) {
            for (String keyword : Set.of("$ref", "$dynamicRef", "$recursiveRef")) {
                if (node.has(keyword) && !node.path(keyword).asText().startsWith("#")) {
                    throw new IllegalArgumentException("JSON Schemas must use local references: " + keyword);
                }
            }
        }
        node.forEach(ReleaseServices::checkReferences);
    }
}
