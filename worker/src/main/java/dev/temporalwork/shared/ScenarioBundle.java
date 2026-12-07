package dev.temporalwork.shared;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static dev.temporalwork.plugin.JsonValues.optionalObject;
import static dev.temporalwork.plugin.JsonValues.requiredText;

public final class ScenarioBundle {
    public static final int SOURCE_LIMIT = 24 * 1024 * 1024;
    public static final int RELEASE_LIMIT = 128 * 1024 * 1024;
    public static final String INDEX = "managed-release-index.json";

    private ScenarioBundle() {}

    public static String path(String name) {
        if (name.isBlank() || name.startsWith("/") || name.contains("\\") || name.contains(":")
                || name.length() > 250 || name.chars().anyMatch(c -> c < 32)
                || !Path.of(name).normalize().toString().equals(name) || name.startsWith("../") ||
                name.equals("..") || name.equals(".")) {
            throw new IllegalArgumentException("Invalid bundle path: " + name);
        }
        return name;
    }

    public static String entry(String name) {
        path(name);
        if (!name.matches("(?i).+\\.ya?ml")) throw new IllegalArgumentException("Entry must be a YAML scenario");
        return name;
    }

    public static Map<String, byte[]> read(byte[] archive, boolean trusted) throws IOException {
        int limit = trusted ? RELEASE_LIMIT : SOURCE_LIMIT;
        if (archive == null || archive.length > limit) throw new IllegalArgumentException("ZIP exceeds size limit");
        int total = 0;
        Map<String, byte[]> files = new LinkedHashMap<>();
        try (var zip = new ZipInputStream(new ByteArrayInputStream(archive), StandardCharsets.UTF_8)) {
            for (ZipEntry item; (item = zip.getNextEntry()) != null; ) {
                if (item.isDirectory()) continue;
                String name = path(item.getName());
                if (!trusted && (!name.matches("(?i).+\\.(ya?ml|json|jslt|docx|desc|txt)")
                        || name.equals(INDEX) || name.matches("managed-worker-[0-9]+\\.yaml")
                        || name.startsWith("managed-plugins/"))) {
                    throw new IllegalArgumentException("File is not allowed in source bundle: " + name);
                }
                if (files.size() >= 256) throw new IllegalArgumentException("Too many ZIP files");
                byte[] data = zip.readNBytes(limit - total + 1);
                total += data.length;
                if (total > limit) throw new IllegalArgumentException("Unpacked ZIP exceeds size limit");
                if (files.putIfAbsent(name, data) != null) throw new IllegalArgumentException("Duplicate ZIP file: " + name);
            }
        }
        if (files.isEmpty()) throw new IllegalArgumentException("ZIP contains no files");
        return files;
    }

    public static void write(Path root, Map<String, byte[]> files) throws IOException {
        for (var entry : files.entrySet()) {
            Path file = root.resolve(path(entry.getKey()));
            Files.createDirectories(file.getParent());
            Files.write(file, entry.getValue());
        }
    }

    public static void checkScenarios(Path scenario, Path root) throws IOException {
        checkScenarios(scenario, root, new HashSet<>());
    }

    private static void checkScenarios(Path scenario, Path root, Set<Path> seen) throws IOException {
        if (!scenario.startsWith(root)) throw new IllegalArgumentException("Scenario must stay inside the release");
        if (!seen.add(scenario)) return;
        if (seen.size() > 24) throw new IllegalArgumentException("Too many scenarios in the release");
        for (var entry : optionalObject(Documents.readYaml(scenario), "workflows").properties()) {
            Path requested = Path.of(requiredText(entry.getValue(), "scenario"));
            if (requested.isAbsolute()) throw new IllegalArgumentException("Subflow paths must be relative");
            Path child = scenario.getParent().resolve(requested).normalize();
            if (!child.startsWith(root)) throw new IllegalArgumentException("Subflow path must stay inside the release");
            child = Documents.releaseFile(root, root.relativize(child).toString());
            checkScenarios(child, root, seen);
        }
    }

    public static void purge(Path directory) throws IOException {
        try (var files = Files.walk(directory)) {
            for (Path file : files.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(file);
        }
    }
}
