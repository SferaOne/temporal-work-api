package dev.temporalwork.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.shared.Documents;
import dev.temporalwork.shared.ScenarioBundle;
import dev.temporalwork.shared.ScenarioCompiler;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static dev.temporalwork.plugin.JsonValues.*;

final class ScenarioImport {
    static final String PACKAGE = "worker-package.json";

    private ScenarioImport() {}

    static Map<String, byte[]> readPackage(byte[] bytes) throws IOException {
        var files = ScenarioBundle.read(bytes, false);
        if (!files.containsKey(PACKAGE)) throw new IllegalArgumentException("ZIP must contain " + PACKAGE);
        return files;
    }

    static Release prepare(Path root, Map<String, byte[]> files, String entry, Path library, String taskQueue,
                           RemoteActivityCatalog remoteCatalog)
            throws IOException {
        ScenarioBundle.write(root, files);
        ObjectNode metadata = files.containsKey(PACKAGE) ? Documents.readJson(root.resolve(PACKAGE)) : null;
        if (metadata != null) {
            if (!Set.of("temporal-work-scenario-1", "temporal-work-scenario-2").contains(metadata.path("format").asText())) {
                throw new IllegalArgumentException("Unsupported worker package format");
            }
            String packagedEntry = requiredText(metadata, "entry");
            if (entry != null && !entry.equals(packagedEntry)) throw new IllegalArgumentException("Entry differs from the worker package");
            entry = packagedEntry;
        }
        ScenarioBundle.entry(entry);
        if (!files.containsKey(entry)) throw new IllegalArgumentException("Scenario is missing from the upload: " + entry);
        Path scenario = Documents.releaseFile(root, entry);
        if (metadata == null) {
            ScenarioBundle.checkScenarios(scenario, root);
        } else {
            for (String filename : files.keySet()) {
                if (!filename.equals(entry) && filename.matches("(?i).+\\.ya?ml")
                        && Documents.readYaml(root.resolve(filename)).has("pipeline")) {
                    throw new IllegalArgumentException("Worker packages can contain only one scenario");
                }
            }
        }

        ObjectNode settings = library == null ? JSON.objectNode() : Documents.readYaml(library);
        String queue = taskQueue == null ? text(settings, "task-queue", null) : taskQueue;
        if (metadata != null) {
            queue = requiredText(metadata, "task-queue");
            if (taskQueue != null && !taskQueue.equals(queue)) {
                throw new IllegalArgumentException("Task queue differs from the worker package");
            }
        }
        if (queue == null || queue.isBlank()) {
            throw new IllegalArgumentException("Specify task_queue or configure WORKER_TASK_QUEUE");
        }
        ObjectNode childQueues = metadata == null ? null : optionalObject(metadata, "child-queues");
        var input = metadata == null ? ScenarioCompiler.compile(scenario, JSON.objectNode(), JSON.objectNode())
                : ScenarioCompiler.compilePackage(scenario, JSON.objectNode(), childQueues);
        var manifest = JSON.objectNode().put("scenario", entry).put("task-queue", queue);
        for (String setting : Set.of("target", "namespace")) {
            if (settings.has(setting)) manifest.put(setting, requiredText(settings, setting));
        }
        Set<String> activities = ScenarioCompiler.usedActivities(input.steps());
        if (metadata == null) {
            collectSubflows(input.subflows(), activities, manifest.putObject("queue-overrides"), queue);
        } else {
            manifest.set("package-child-queues", childQueues);
        }

        boolean pinned = metadata != null && metadata.path("format").asText().equals("temporal-work-scenario-2");
        ObjectNode schemas = pinned ? JSON.objectNode() : librarySection(library, settings, "schemas");
        schemas.setAll(bundleSection(root, files.keySet(), "schemas"));
        manifest.set("schemas", schemas);
        ObjectNode scenarioDocument = Documents.readYaml(scenario);
        String inputSchema = text(scenarioDocument, "start-context-schema",
                text(metadata == null ? JSON.objectNode() : metadata, "start-context-schema",
                        pinned ? null : text(optionalObject(settings, "start-context-schemas"), entry, null)));
        if (inputSchema != null) manifest.put("start-context-schema", inputSchema);

        ObjectNode pins = pinned ? object(metadata.path("plugins"), "plugins") : null;
        if (pinned && metadata.has("configuration-schemas")) {
            if (metadata.path("activity-contract-version").asInt() != 1) {
                throw new IllegalArgumentException("Unsupported activity contract version");
            }
            manifest.set("configuration-schemas", object(metadata.path("configuration-schemas"), "configuration schemas"));
        }
        if (!activities.isEmpty()) {
            configureActivities(root, files, library, settings, activities, manifest,
                    metadata == null ? JSON.objectNode() : optionalObject(metadata, "connections"), remoteCatalog, pins);
        } else if (pinned && !pins.isEmpty()) {
            throw new IllegalArgumentException("Plugin pins must match the activities used by the package");
        }
        return Release.fromDocument(root, manifest);
    }

    private static void configureActivities(Path root, Map<String, byte[]> files, Path library, ObjectNode settings,
                                            Set<String> activities, ObjectNode manifest, ObjectNode connectionOverrides,
                                            RemoteActivityCatalog remoteCatalog, ObjectNode pins) throws IOException {
        if (library == null && remoteCatalog == null) {
            throw new IllegalArgumentException("Activity library is not configured. Set WORKER_ACTIVITY_CATALOG_URL and WORKER_ACTIVITY_CATALOG_LOCK "
                    + "or use WORKER_ACTIVITY_LIBRARY for local PF4J jars");
        }

        ObjectNode catalog = pins == null ? librarySection(library, settings, "catalog") : JSON.objectNode();
        catalog.setAll(bundleSection(root, files.keySet(), "catalog"));
        ObjectNode bindings = pins == null ? optionalObject(settings, "bindings").deepCopy() : JSON.objectNode();
        if (files.containsKey("bindings.yaml")) bindings.setAll(Documents.readYaml(root.resolve("bindings.yaml")));
        ObjectNode connections = pins == null ? librarySection(library, settings, "connections") : JSON.objectNode();
        for (var override : connectionOverrides.properties()) {
            connections.withObjectProperty(override.getKey()).setAll(object(override.getValue(), override.getKey()));
        }
        ObjectNode plugins = optionalObject(settings, "plugins");
        var selectedOperations = manifest.putObject("catalog");
        var selectedConnections = manifest.putObject("connections");
        var selectedBindings = manifest.putObject("bindings");
        var selectedPlugins = manifest.putArray("plugins");
        Set<String> stagedPlugins = new LinkedHashSet<>();
        long remaining = ScenarioBundle.RELEASE_LIMIT;
        for (byte[] contents : files.values()) remaining -= contents.length;
        for (String activity : activities) {
            String reference = text(bindings, activity, catalog.has(activity) ? activity : activity + "@1");
            ObjectNode definition = object(catalog.path(reference), "Missing catalog operation " + reference + " for " + activity);
            String pluginId = requiredText(definition, "plugin");
            if (stagedPlugins.add(pluginId)) {
                if (!pluginId.matches("[A-Za-z0-9_-]+")) throw new IllegalArgumentException("Invalid plugin ID: " + pluginId);
                String relative = ".worker-library/" + pluginId + ".jar";
                Path destination = root.resolve(relative);
                String version;
                String actual;
                var pin = pins == null ? null : RemoteActivityCatalog.Artifact.from(pins.path(pluginId));
                if (remoteCatalog != null) {
                    var artifact = remoteCatalog.artifact(pluginId);
                    if (pin != null && !pin.equals(artifact)) {
                        throw new IllegalArgumentException("Package pin differs from the trusted catalog for " + pluginId);
                    }
                    remaining -= remoteCatalog.download(pluginId, artifact, destination, remaining);
                    version = artifact.version();
                    actual = artifact.sha256();
                } else {
                    if (!plugins.has(pluginId)) {
                        throw new IllegalArgumentException("Plugin is missing from the activity library: " + pluginId
                                + " (plugins." + pluginId + " in " + library.getFileName() + ")");
                    }
                    ObjectNode plugin = object(plugins.get(pluginId), "Activity library plugins." + pluginId);
                    version = requiredText(plugin, "version");
                    remaining = copy(libraryFile(library, requiredText(plugin, "jar")), destination, remaining);
                    actual = PluginRegistry.digest(destination);
                    String trustedSha256 = text(plugin, "sha256", pin == null ? actual : null);
                    if (!actual.equalsIgnoreCase(trustedSha256) || pin != null
                            && (!version.equals(pin.version()) || !actual.equals(pin.sha256()))) {
                        throw new IllegalArgumentException("Checksum or version differs for library plugin " + pluginId);
                    }
                }
                selectedPlugins.addObject().put("id", pluginId).put("version", version)
                        .put("jar", relative).put("sha256", actual);
            }
            String connection = text(definition, "connection", null);
            if (connection != null) {
                selectedConnections.set(connection, object(connections.path(connection), "Missing library connection " + connection));
            }
            selectedOperations.set(reference, definition);
            selectedBindings.put(activity, reference);
        }
        if (pins != null) {
            if (pins.size() != stagedPlugins.size()) {
                throw new IllegalArgumentException("Plugin pins must match the activities used by the package");
            }
            return;
        }
        for (var resource : optionalObject(settings, "resources").properties()) {
            String relative = ScenarioBundle.path(resource.getKey());
            if (!relative.startsWith("resources/")) throw new IllegalArgumentException("Library resources must use resources/");
            if (!files.containsKey(relative)) {
                remaining = copy(libraryFile(library, requiredText(settings.path("resources"), relative)),
                        root.resolve(relative), remaining);
            }
        }
    }

    private static void collectSubflows(ObjectNode subflows, Set<String> activities, ObjectNode queues, String queue) {
        for (JsonNode child : subflows) {
            queues.put(requiredText(child, "task_queue"), queue);
            activities.addAll(ScenarioCompiler.usedActivities(array(child.path("steps"), "subflow.steps")));
            collectSubflows(optionalObject(child, "subflows"), activities, queues, queue);
        }
    }

    private static ObjectNode bundleSection(Path root, Set<String> files, String name) throws IOException {
        for (String filename : new String[]{"java-" + name + ".yaml", "java-" + name + ".yml", name + ".yaml", name + ".yml"}) {
            if (files.contains(filename)) return Documents.readYaml(root.resolve(filename));
        }
        var matches = files.stream()
                .filter(path -> Path.of(path).getFileName().toString().toLowerCase(Locale.ROOT)
                        .matches("(?:java-)?" + name + "\\.ya?ml"))
                .sorted().toList();
        if (matches.size() > 1) throw new IllegalArgumentException("Multiple " + name + " documents in the upload");
        return matches.isEmpty() ? JSON.objectNode() : Documents.readYaml(root.resolve(matches.getFirst()));
    }

    private static ObjectNode librarySection(Path library, ObjectNode settings, String name) throws IOException {
        String file = text(settings, name + "-file", null);
        return file == null ? optionalObject(settings, name).deepCopy() : Documents.readYaml(libraryFile(library, file));
    }

    private static Path libraryFile(Path library, String path) {
        return library.getParent().resolve(path).normalize();
    }

    private static long copy(Path source, Path destination, long remaining) throws IOException {
        long size = Files.size(source);
        if (size > remaining) throw new IllegalArgumentException("Scenario and library files exceed the release size limit");
        Files.createDirectories(destination.getParent());
        Files.copy(source, destination);
        return remaining - size;
    }
}
