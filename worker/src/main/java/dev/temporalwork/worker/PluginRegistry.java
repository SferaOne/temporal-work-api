package dev.temporalwork.worker;

import dev.temporalwork.shared.Documents;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityProvider;
import dev.temporalwork.plugin.ActivityRequest;
import com.fasterxml.jackson.databind.JsonNode;
import org.pf4j.DefaultPluginManager;
import org.pf4j.PluginState;
import org.pf4j.PluginWrapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceConfigurationError;
import java.util.concurrent.Callable;

import static dev.temporalwork.plugin.JsonValues.object;
import static dev.temporalwork.plugin.JsonValues.requiredText;

final class PluginRegistry implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(PluginRegistry.class);

    private final DefaultPluginManager manager;
    private final Map<String, ActivityHandler> bindings = new LinkedHashMap<>();
    private final List<ActivityHandler> ownedHandlers = new ArrayList<>();
    private boolean closed;

    private PluginRegistry(Path directory, String hostVersion) {
        manager = new DefaultPluginManager(directory);
        manager.setSystemVersion(hostVersion);
    }

    static PluginRegistry open(Release release, String hostVersion) throws Exception {
        return open(release, hostVersion, false);
    }

    static PluginRegistry open(Release release, String hostVersion, boolean validationOnly) throws Exception {
        PluginRegistry registry = new PluginRegistry(release.directory(), hostVersion);
        try {
            registry.load(release, validationOnly);
            return registry;
        } catch (Exception | LinkageError | ServiceConfigurationError failure) {
            try {
                registry.close();
            } catch (Exception closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    ActivityHandler handler(String name) {
        return bindings.get(name);
    }

    List<String> activityNames() {
        return List.copyOf(bindings.keySet());
    }

    private void load(Release release, boolean validationOnly) throws Exception {
        Map<String, String> versions = new LinkedHashMap<>();
        for (JsonNode plugin : release.plugins()) {
            String id = requiredText(plugin, "id");
            String version = requiredText(plugin, "version");
            if (versions.putIfAbsent(id, version) != null) {
                throw new IllegalArgumentException("Duplicate plugin " + id);
            }
            String jarPath = requiredText(plugin, "jar");
            LOG.debug("Loading PF4J plugin {}@{} from {}", id, version, jarPath);
            Path jar = Documents.releaseFile(release.directory(), jarPath);
            if (!jar.getFileName().toString().endsWith(".jar")
                    || !digest(jar).equalsIgnoreCase(requiredText(plugin, "sha256"))) {
                throw new IllegalArgumentException("Invalid JAR or SHA-256 for plugin " + id);
            }
            String loaded = manager.loadPlugin(jar);
            PluginWrapper wrapper = manager.getPlugin(id);
            if (!id.equals(loaded) || wrapper == null || !version.equals(wrapper.getDescriptor().getVersion())) {
                throw new IllegalArgumentException("JAR manifest does not match plugin " + id + "@" + version);
            }
        }
        manager.startPlugins();

        Map<String, Map<String, ActivityProvider>> providers = new LinkedHashMap<>();
        for (String id : versions.keySet()) {
            if (manager.getPlugin(id).getPluginState() != PluginState.STARTED) {
                throw new IllegalArgumentException("Plugin did not start or requires a different host version: " + id);
            }
            Map<String, ActivityProvider> kinds = new LinkedHashMap<>();
            for (ActivityProvider provider : manager.getExtensions(ActivityProvider.class, id)) {
                if (kinds.putIfAbsent(provider.kind(), provider) != null) {
                    throw new IllegalArgumentException("Duplicate provider kind " + provider.kind() + " in " + id);
                }
            }
            if (kinds.isEmpty()) {
                throw new IllegalArgumentException("No ActivityProvider extension in " + id);
            }
            providers.put(id, kinds);
        }

        ReleaseServices services = new ReleaseServices(release, validationOnly);
        Map<String, ActivityHandler> byReference = new LinkedHashMap<>();
        for (Map.Entry<String, JsonNode> binding : release.bindings().properties()) {
            String reference = requiredText(release.bindings(), binding.getKey());
            ActivityHandler handler = byReference.get(reference);
            if (handler == null) {
                ObjectNode definition = object(release.catalog().path(reference), "catalog." + reference);
                services.validateConfiguration(reference, definition);
                String plugin = requiredText(definition, "plugin");
                String kind = requiredText(definition, "kind");
                if (kind.equals("remap")) {
                    services.requireSchema(requiredText(definition, "source-schema"));
                    services.requireSchema(requiredText(definition, "target-schema"));
                }
                ActivityProvider provider = providers.getOrDefault(plugin, Map.of()).get(kind);
                if (provider == null) {
                    throw new IllegalArgumentException("Operation " + reference + " requires " + plugin + "/" + kind);
                }
                try {
                    ClassLoader loader = provider.getClass().getClassLoader();
                    ActivityHandler created = withLoader(loader, () ->
                            Objects.requireNonNull(provider.create(definition.deepCopy(), services)));
                    handler = scoped(created, loader);
                } catch (Exception failure) {
                    throw new IllegalArgumentException("Invalid operation " + reference + ": " + failure.getMessage(), failure);
                }
                byReference.put(reference, handler);
                ownedHandlers.add(handler);
            }
            bindings.put(binding.getKey(), handler);
            LOG.debug("Bound activity {} to {}", binding.getKey(), reference);
        }
    }

    private static ActivityHandler scoped(ActivityHandler handler, ClassLoader loader) {
        return new ActivityHandler() {
            @Override
            public JsonNode execute(ActivityRequest request) throws Exception {
                return withLoader(loader, () -> handler.execute(request));
            }

            @Override
            public boolean acceptsRequestConfig() {
                return handler.acceptsRequestConfig();
            }

            @Override
            public JsonNode destinationStatus() throws Exception {
                return withLoader(loader, handler::destinationStatus);
            }

            @Override
            public void close() throws Exception {
                withLoader(loader, () -> {
                    handler.close();
                    return null;
                });
            }
        };
    }

    private static <T> T withLoader(ClassLoader loader, Callable<T> operation) throws Exception {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        try {
            thread.setContextClassLoader(loader);
            return operation.call();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    static String digest(Path file) throws IOException {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            try (InputStream input = new DigestInputStream(Files.newInputStream(file), sha256)) {
                input.transferTo(java.io.OutputStream.nullOutputStream());
            }
            return HexFormat.of().formatHex(sha256.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    @Override
    public synchronized void close() throws Exception {
        if (closed) {
            return;
        }
        closed = true;
        Exception failure = null;
        try {
            for (ActivityHandler handler : ownedHandlers.reversed()) {
                try {
                    handler.close();
                } catch (Exception closeFailure) {
                    if (failure == null) {
                        failure = closeFailure;
                    } else {
                        failure.addSuppressed(closeFailure);
                    }
                }
            }
        } finally {
            try {
                manager.stopPlugins();
            } finally {
                manager.unloadPlugins();
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
