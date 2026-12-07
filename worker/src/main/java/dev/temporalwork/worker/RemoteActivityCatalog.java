package dev.temporalwork.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.shared.Documents;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static dev.temporalwork.plugin.JsonValues.*;

final class RemoteActivityCatalog {
    private final String baseUrl;
    private final ObjectNode plugins;

    RemoteActivityCatalog(String baseUrl, Path lock) throws IOException {
        URI uri = URI.create(baseUrl);
        boolean loopback = "127.0.0.1".equals(uri.getHost()) || "[::1]".equals(uri.getHost());
        if (uri.getHost() == null || uri.getRawUserInfo() != null || uri.getRawQuery() != null
                || uri.getRawFragment() != null || !uri.normalize().equals(uri)
                || !("https".equals(uri.getScheme()) || loopback && "http".equals(uri.getScheme()))) {
            throw new IllegalArgumentException("Activity catalog requires HTTPS or loopback HTTP");
        }
        this.baseUrl = baseUrl.replaceFirst("/+$", "");
        var manifest = Documents.readJson(lock);
        if (!"temporal-activity-catalog-1".equals(manifest.path("format").asText())) {
            throw new IllegalArgumentException("Unsupported activity catalog lock format");
        }
        this.plugins = object(manifest.path("plugins"), "catalog lock plugins");
    }

    static RemoteActivityCatalog configured(String url, String lock) throws IOException {
        if (url.isBlank() != lock.isBlank()) {
            throw new IllegalArgumentException("Configure both worker.activity.catalog.url and worker.activity.catalog.lock");
        }
        return url.isBlank() ? null : new RemoteActivityCatalog(url, Path.of(lock));
    }

    record Artifact(String version, String sha256) {
        static Artifact from(JsonNode node) {
            var definition = object(node, "plugin pin");
            String version = requiredText(definition, "version");
            String sha256 = requiredText(definition, "sha256");
            if (!version.matches("[A-Za-z0-9][A-Za-z0-9._+-]{0,80}") || !sha256.matches("[a-f0-9]{64}")) {
                throw new IllegalArgumentException("Invalid plugin version or SHA-256");
            }
            return new Artifact(version, sha256);
        }
    }

    Artifact artifact(String id) {
        if (!id.matches("[A-Za-z0-9_-]+")) throw new IllegalArgumentException("Invalid plugin ID");
        if (!plugins.has(id)) throw new IllegalArgumentException("Plugin is not pinned in the activity catalog lock: " + id);
        return Artifact.from(plugins.path(id));
    }

    long download(String id, Artifact artifact, Path destination, long limit) throws IOException {
        var url = URI.create(baseUrl + "/plugins/" + id + "/" + artifact.version() + "/" + artifact.sha256() + ".jar");
        var connection = (HttpURLConnection) url.toURL().openConnection();
        connection.setInstanceFollowRedirects(false);
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(10000);
        try {
            int status = connection.getResponseCode();
            if (status != 200) throw new IOException("Activity catalog returned HTTP " + status + " for plugin " + id);
            if (connection.getContentLengthLong() > limit) throw new IOException("Activity catalog plugin exceeds size limit");
            Files.createDirectories(destination.getParent());
            long total = 0;
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(30);
            try (var input = connection.getInputStream();
                 var output = Files.newOutputStream(destination, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                byte[] buffer = new byte[16384];
                for (int count; (count = input.read(buffer)) != -1;) {
                    total += count;
                    if (total > limit) throw new IOException("Activity catalog plugin exceeds size limit");
                    if (System.nanoTime() > deadline) throw new IOException("Activity catalog download timed out");
                    output.write(buffer, 0, count);
                }
            }
            if (!PluginRegistry.digest(destination).equals(artifact.sha256())) {
                throw new IllegalArgumentException("Checksum differs for catalog plugin " + id);
            }
            return total;
        } finally {
            connection.disconnect();
        }
    }
}
