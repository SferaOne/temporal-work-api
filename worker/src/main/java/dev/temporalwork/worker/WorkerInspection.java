package dev.temporalwork.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static dev.temporalwork.plugin.JsonValues.JSON;

final class WorkerInspection {
    private WorkerInspection() {}

    static ObjectNode configuration(WorkerHost host) {
        var result = JSON.objectNode().put("state", host == null ? "EMPTY" : "LOADED");
        if (host == null) return result;
        var release = host.release;
        result.put("namespace", release.namespace()).put("task_queue", release.queue());
        var plugins = result.putArray("plugins");
        release.plugins().forEach(plugin -> plugins.addObject().put("id", plugin.path("id").asText())
                .put("version", plugin.path("version").asText()));
        var activities = result.putArray("activities");
        for (var binding : release.bindings().properties()) {
            var definition = release.catalog().path(binding.getValue().asText());
            var item = activities.addObject().put("name", binding.getKey()).put("operation", binding.getValue().asText());
            for (String key : List.of("kind", "plugin", "connection", "method", "topic", "subject", "mode", "service")) {
                if (definition.path(key).isTextual()) item.put(key, definition.path(key).asText());
            }
        }
        var services = result.putObject("connections");
        release.connections().properties().forEach(connection -> {
            var service = services.putObject(connection.getKey());
            for (String key : List.of("delivery", "security", "security-protocol", "plaintext", "port", "redis-mode", "tls")) {
                var value = connection.getValue().get(key);
                if (value != null && value.isValueNode()) service.set(key, value);
            }
        });
        var schemas = result.putArray("schemas");
        release.schemas().fieldNames().forEachRemaining(schemas::add);
        var childQueues = result.putObject("child_queues");
        if (release.packageChildQueues() != null) childQueues.setAll(release.packageChildQueues());
        else childQueues.setAll(release.queueOverrides());
        return result;
    }

    static ObjectNode dependencies(WorkerRuntime runtime) {
        var host = runtime.current();
        var result = JSON.objectNode()
                .put("temporal", host == null ? "NOT_CONFIGURED" : host.ready() ? "UP" : "DOWN");
        var services = result.putObject("services");
        var destinations = result.putObject("destinations");
        if (host == null) return result;
        var jobs = new ArrayList<Callable<JsonNode>>();
        var responses = new ArrayList<ObjectNode>();
        for (var connection : host.release.connections().properties()) {
            JsonNode config = connection.getValue();
            ObjectNode state = services.putObject(connection.getKey());
            state.put("check", "TCP");
            responses.add(state);
            jobs.add(() -> probeConnection(config));
        }
        for (var binding : host.release.bindings().properties()) {
            var definition = host.release.catalog().path(binding.getValue().asText());
            String kind = definition.path("kind").asText();
            if (!(kind.equals("kafka.publish") || kind.equals("nats.publish"))) continue;
            var state = destinations.putObject(binding.getKey()).put("check", "METADATA");
            if (kind.equals("kafka.publish")) state.put("topic", definition.path("topic").asText());
            else state.put("subject", definition.path("subject").asText());
            responses.add(state);
            jobs.add(() -> host.destinationStatus(binding.getKey()));
        }
        var executor = Executors.newFixedThreadPool(8, Thread.ofVirtual().factory());
        try {
            var checks = executor.invokeAll(jobs, 2500, TimeUnit.MILLISECONDS);
            for (int i = 0; i < checks.size(); i++) {
                var state = responses.get(i);
                try {
                    if (checks.get(i).get() instanceof ObjectNode data) state.setAll(data);
                    else state.put("status", "UNVERIFIED");
                } catch (java.util.concurrent.CancellationException failure) {
                    state.put("status", "TIMEOUT");
                } catch (java.util.concurrent.ExecutionException failure) {
                    state.put("status", "UNKNOWN");
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            executor.shutdownNow();
        }
        return result;
    }

    private static ObjectNode probeConnection(JsonNode config) {
        String address;
        int port;
        if (config.has("base-url")) {
            address = config.path("base-url").asText();
            port = address.startsWith("https:") ? 443 : 80;
        } else if (config.has("bootstrap-servers")) {
            address = config.path("bootstrap-servers").asText();
            port = 9092;
        } else if (config.has("servers")) {
            address = config.path("servers").asText();
            port = config.has("redis-mode") ? 6379 : 4222;
        } else if (config.has("target")) {
            address = config.path("target").asText().replaceFirst("^dns:///", "");
            port = 443;
        } else if ("smtp".equals(config.path("delivery").asText())) {
            address = config.path("host").asText();
            port = config.path("port").asInt("tls".equals(config.path("security").asText()) ? 465 : 587);
        } else if (config.has("host") && !config.has("delivery")) {
            address = config.path("host").asText();
            port = config.path("port").asInt(config.path("tls").asBoolean() ? 5671 : 5672);
        } else {
            return JSON.objectNode().put("status", "UNVERIFIED");
        }
        for (String candidate : address.split(",", 5)) {
            try {
                String endpoint = candidate.strip();
                URI uri = URI.create(endpoint.contains("://") ? endpoint : "tcp://" + endpoint);
                if (uri.getHost() == null) continue;
                try (var socket = new Socket()) {
                    socket.connect(new InetSocketAddress(uri.getHost(), uri.getPort() < 0 ? port : uri.getPort()), 550);
                }
                return JSON.objectNode().put("status", "UP");
            } catch (IllegalArgumentException | java.io.IOException failure) {
                // Try another configured broker.
            }
        }
        return JSON.objectNode().put("status", "UNREACHABLE");
    }
}
