package dev.temporalwork.worker;

import com.fasterxml.jackson.databind.JsonNode;
import dev.temporalwork.shared.Documents;
import dev.temporalwork.shared.ScenarioBundle;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static dev.temporalwork.plugin.JsonValues.*;
import static org.springframework.http.HttpStatus.*;

final class WorkerRuntime implements AutoCloseable {
    private final String version;
    private final Path activityLibrary;
    private final String taskQueue;
    private final Path releaseRoot;
    private final Set<String> allowedPlugins;
    private final RemoteActivityCatalog remoteCatalog;
    private final Path persistedPackage;
    private volatile WorkerHost current;
    private volatile String packageSha256;
    private Path uploaded;
    private boolean closed;

    WorkerRuntime(String version, String activityLibrary, String taskQueue, Path releaseRoot, Set<String> allowedPlugins,
                  RemoteActivityCatalog remoteCatalog) {
        this(version, activityLibrary, taskQueue, releaseRoot, allowedPlugins, remoteCatalog, null);
    }

    WorkerRuntime(String version, String activityLibrary, String taskQueue, Path releaseRoot, Set<String> allowedPlugins,
                  RemoteActivityCatalog remoteCatalog, Path stateDirectory) {
        this.persistedPackage = stateDirectory == null ? null : stateDirectory.resolve("installed.zip");
        this.version = version;
        this.remoteCatalog = remoteCatalog;
        this.activityLibrary = activityLibrary.isBlank() ? null : Path.of(activityLibrary).toAbsolutePath().normalize();
        this.taskQueue = taskQueue.isBlank() ? null : taskQueue;
        this.releaseRoot = releaseRoot;
        this.allowedPlugins = allowedPlugins;
    }

    WorkerHost current() { return current; }
    String packageSha256() { return packageSha256; }

    synchronized void restorePackage() throws Exception {
        if (persistedPackage != null && !Files.notExists(persistedPackage)) startZip(persistedPackage);
    }

    synchronized void startZip(Path path) throws Exception {
        requireEmpty();
        if (Files.size(path) > ScenarioBundle.SOURCE_LIMIT) {
            throw new IllegalArgumentException("Scenario ZIP exceeds size limit");
        }
        byte[] bytes = Files.readAllBytes(path);
        activatePackage(bytes, sha256(bytes), null);
    }

    synchronized void installPackage(byte[] bytes) throws Exception {
        String digest = sha256(bytes);
        if (!closed && current != null && digest.equals(packageSha256)) return;
        requireEmpty();
        if (persistedPackage == null) {
            activatePackage(bytes, digest, null);
            return;
        }
        Path directory = Files.createDirectories(persistedPackage.getParent());
        Path candidate = Files.createTempFile(directory, "install-", ".zip");
        try {
            Files.write(candidate, bytes);
            activatePackage(bytes, digest, candidate);
        } finally {
            Files.deleteIfExists(candidate);
        }
    }

    private void activatePackage(byte[] bytes, String digest, Path candidate) throws Exception {
        activateScenario(ScenarioImport.readPackage(bytes), null, null, digest, candidate);
    }

    private static String sha256(byte[] bytes) throws java.security.NoSuchAlgorithmException {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    synchronized void start(Path manifest) throws Exception {
        requireEmpty();
        if (manifest.toString().toLowerCase(Locale.ROOT).endsWith(".zip")) {
            if (Files.size(manifest) > ScenarioBundle.SOURCE_LIMIT) {
                throw new IllegalArgumentException("Scenario ZIP exceeds size limit");
            }
            importScenario(Files.readAllBytes(manifest), true, null, null);
        } else {
            current = WorkerHost.start(manifest, version);
        }
    }

    synchronized void upload(byte[] bytes, boolean zip, String manifest) throws Exception {
        requireEmpty();
        if (!zip) {
            Path installed = releaseRoot.toRealPath();
            activateYaml(bytes, installed);
            return;
        }
        Path root = Files.createTempDirectory("worker-release-").toRealPath();
        try {
            ScenarioBundle.write(root, ScenarioBundle.read(bytes, true));
            Path entry = Documents.releaseFile(root, ScenarioBundle.entry(manifest));
            validateUpload(entry, root);
            current = WorkerHost.start(entry, version);
            uploaded = root;
        } finally {
            if (!root.equals(uploaded)) ScenarioBundle.purge(root);
        }
    }

    synchronized void importScenario(byte[] bytes, boolean zip, String entry, String requestedQueue) throws Exception {
        requireEmpty();
        String filename = zip ? entry : ScenarioBundle.entry(entry == null ? "scenario.yaml" : entry);
        var files = zip ? ScenarioBundle.read(bytes, false) : Map.of(filename, bytes);
        boolean packaged = zip && files.containsKey(ScenarioImport.PACKAGE);
        if (zip && entry == null && !packaged) throw new IllegalArgumentException("Specify entry for a scenario ZIP");
        activateScenario(files, filename, requestedQueue == null && !packaged ? taskQueue : requestedQueue,
                packaged ? sha256(bytes) : null, null);
    }

    private void activateScenario(Map<String, byte[]> files, String filename, String queue, String digest, Path candidate)
            throws Exception {
        Path root = Files.createTempDirectory("worker-scenario-").toRealPath();
        WorkerHost prepared = null;
        try {
            Release release = ScenarioImport.prepare(root, files, filename, activityLibrary, queue, remoteCatalog);
            prepared = WorkerHost.start(release, version);
            if (candidate != null) {
                Files.move(candidate, persistedPackage, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            }
            uploaded = root;
            packageSha256 = digest;
            current = prepared;
        } finally {
            if (!root.equals(uploaded)) {
                try {
                    if (prepared != null) prepared.close();
                } finally {
                    ScenarioBundle.purge(root);
                }
            }
        }
    }

    private void activateYaml(byte[] bytes, Path installed) throws Exception {
        Path entry = Files.createTempFile(installed, ".worker-manifest-", ".yaml");
        try {
            Files.write(entry, bytes);
            validateUpload(entry, installed);
            current = WorkerHost.start(entry, version);
        } finally { Files.deleteIfExists(entry); }
    }

    private void validateUpload(Path manifest, Path root) throws IOException {
        Release release = Release.read(manifest);
        if (release.scenario() == null) throw new IllegalArgumentException("scenario is required in the worker manifest");
        ScenarioBundle.checkScenarios(release.scenario(), root);
        for (JsonNode plugin : release.plugins()) {
            String digest = requiredText(plugin, "sha256").toLowerCase(Locale.ROOT);
            if (!allowedPlugins.contains(digest)) throw new ResponseStatusException(FORBIDDEN, "Plugin SHA-256 is not approved");
        }
    }

    private void requireEmpty() {
        if (closed) throw new ResponseStatusException(SERVICE_UNAVAILABLE, "Worker is stopping");
        if (current != null) throw new ResponseStatusException(CONFLICT, "Worker already has a scenario");
    }

    @Override public synchronized void close() throws Exception {
        closed = true;
        var worker = current;
        current = null;
        packageSha256 = null;
        try { if (worker != null) worker.close(); }
        finally { if (uploaded != null) ScenarioBundle.purge(uploaded); }
    }
}
