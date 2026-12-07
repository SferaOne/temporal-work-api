package dev.temporalwork.shared;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;

import static dev.temporalwork.plugin.JsonValues.object;

public final class Documents {
    public static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private Documents() {}

    public static ObjectNode readYaml(Path file) throws IOException {
        LoaderOptions options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        try (Reader reader = Files.newBufferedReader(file)) {
            Object document = new Yaml(new SafeConstructor(options)).load(reader);
            JsonNode tree = JSON.valueToTree(document);
            return object(tree, file.toString());
        } catch (IllegalArgumentException | org.yaml.snakeyaml.error.YAMLException failure) {
            throw new IllegalArgumentException(file + ": " + failure.getMessage(), failure);
        }
    }

    public static ObjectNode readJson(Path file) throws IOException {
        return object(JSON.readTree(Files.readString(file)), file.toString());
    }

    public static Path releaseFile(Path root, String relativePath) throws IOException {
        Path candidate = Path.of(relativePath);
        if (candidate.isAbsolute()) {
            throw new IllegalArgumentException("Release path must be relative: " + relativePath);
        }
        Path resolved = root.resolve(candidate).toRealPath();
        if (!resolved.startsWith(root) || !Files.isRegularFile(resolved)) {
            throw new IllegalArgumentException("Not a file inside the release: " + relativePath);
        }
        return resolved;
    }
}
