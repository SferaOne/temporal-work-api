package dev.temporalwork.worker;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import dev.temporalwork.shared.Documents;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.PermanentActivityException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static dev.temporalwork.plugin.JsonValues.JSON;
import static org.junit.jupiter.api.Assertions.*;

final class ActivityContractsTest {
    @TempDir Path work;

    @Test
    void remapValidatesBothSidesOfJslt() throws Exception {
        Release manifest = release(input(true, true), "Map", "activity-remap", JSON.objectNode());
        try (var plugins = PluginRegistry.open(manifest, "0.1.0")) {
            var handler = plugins.handler("Map");
            var invalid = JSON.objectNode();
            invalid.putObject("data").put("amount", "not-a-number");
            var failure = assertThrows(PermanentActivityException.class,
                    () -> handler.execute(new ActivityRequest(invalid, "wf", "run", "map", null)));
            assertTrue(failure.getMessage().contains("Shape@1"));
            var valid = JSON.objectNode();
            valid.putObject("data").put("amount", 23);
            assertEquals(24, handler.execute(new ActivityRequest(valid, "wf", "run", "map", null)).path("mapped").asInt());
            valid.withObjectProperty("data").put("amount", -1);
            var invalidOutput = assertThrows(PermanentActivityException.class,
                    () -> handler.execute(new ActivityRequest(valid, "wf", "run", "map", null)));
            assertTrue(invalidOutput.getMessage().contains("Mapped@1"));
        }
    }

    @Test
    void httpIterationValidatesListBeforeRequests() throws Exception {
        var requests = new CopyOnWriteArrayList<String>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/parties/", exchange -> {
            try (exchange) {
                var request = exchange.getRequestURI().getPath();
                requests.add(request + "=" + exchange.getRequestHeaders().getFirst("X-Test"));
                byte[] body = encode("{\"id\":\"" + request.substring("/parties/".length()) + "\"}");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        try {
            ObjectNode connections = JSON.objectNode();
            connections.putObject("profiles").put("base-url", "http://127.0.0.1:" + server.getAddress().getPort())
                    .putObject("headers").put("X-Test", "test-only");
            var files = Map.of(
                    "scenario.yaml", encode("""
                            pipeline:
                              name: Iterate
                              steps:
                                - {name: profiles, activity: Lookup}
                            """),
                    "catalog.yaml", encode("""
                            Lookup@1:
                              plugin: activity-http
                              kind: http
                              connection: profiles
                              method: GET
                              url: /parties/{party_id}
                              path-params: {party_id: item.targetId}
                              items: ctx.data.requests
                              items-schema: Requests@1
                              response-transform: join.jslt
                              result-schema: Results@1
                              result-key: resolved
                            """),
                    "schemas.yaml", encode("""
                            Requests@1:
                              type: array
                              items:
                                type: object
                                required: [role, targetId]
                                properties:
                                  role: {type: string}
                                  targetId: {type: string, minLength: 1}
                            Results@1:
                              type: array
                              items:
                                type: object
                                required: [role, person]
                                properties:
                                  role: {type: string}
                                  person: {type: object}
                            """),
                    "join.jslt", encode("{\"role\": .item.role, \"person\": .response}"));
            Release manifest = release(files, "Lookup", "activity-http", connections);
            try (var plugins = PluginRegistry.open(manifest, "0.1.0")) {
                var handler = plugins.handler("Lookup");
                var context = JSON.objectNode();
                var items = context.putObject("data").putArray("requests");
                items.addObject().put("role", "OWNER").put("targetId", "shared");
                var driver = items.addObject().put("role", "DRIVER");
                var request = new ActivityRequest(context, "wf", "run", "profiles", null);
                assertThrows(PermanentActivityException.class, () -> handler.execute(request));
                assertTrue(requests.isEmpty());

                driver.put("targetId", "shared");
                var result = handler.execute(request).path("resolved");
                assertEquals(List.of("/parties/shared=test-only", "/parties/shared=test-only"), requests);
                assertEquals("OWNER", result.get(0).path("role").asText());
                assertEquals("DRIVER", result.get(1).path("role").asText());
                assertEquals("shared", result.get(1).path("person").path("id").asText());
            }
        } finally {
            server.stop(0);
        }
    }

    private Release release(Map<String, byte[]> files, String activity, String plugin,
                            ObjectNode connections) throws Exception {
        for (var file : files.entrySet()) Files.write(work.resolve(file.getKey()), file.getValue());
        Path jar = Path.of("..", plugin, "build", "libs", plugin + "-0.1.0.jar");
        Path localJar = Files.copy(jar, work.resolve("activity.jar"));
        var manifest = JSON.objectNode().put("scenario", "scenario.yaml").put("task-queue", "contracts");
        manifest.putObject("bindings").put(activity, activity + "@1");
        manifest.putArray("plugins").addObject().put("id", plugin).put("version", "0.1.0")
                .put("jar", "activity.jar").put("sha256", PluginRegistry.digest(localJar));
        manifest.set("connections", connections);
        manifest.set("schemas", Documents.readYaml(work.resolve("schemas.yaml")));
        manifest.set("catalog", Documents.readYaml(work.resolve("catalog.yaml")));
        Path path = work.resolve("release.yaml");
        Documents.JSON.writeValue(path.toFile(), manifest);
        return Release.read(path);
    }

    private static Map<String, byte[]> input(boolean includeSource, boolean includeTarget) {
        Map<String, byte[]> files = new LinkedHashMap<>();
        files.put("scenario.yaml", encode("""
                pipeline:
                  name: SchemaGate
                  steps:
                    - {name: map, type: sequential, activity: Map}
                """));
        files.put("catalog.yaml", encode("""
                Map@1:
                  plugin: activity-remap
                  kind: remap
                  input: ctx.data
                  transform-file: map.jslt
                """ + (includeSource ? "  source-schema: Shape@1\n" : "")
                + (includeTarget ? "  target-schema: Mapped@1\n" : "")));
        files.put("schemas.yaml", encode("""
                Shape@1:
                  type: object
                  required: [amount]
                  properties:
                    amount: {type: integer}
                Mapped@1:
                  type: object
                  required: [mapped]
                  properties:
                    mapped: {type: integer, minimum: 2}
                """));
        files.put("map.jslt", encode("{\"mapped\": .amount + 1}"));
        return files;
    }

    private static byte[] encode(String value) { return value.getBytes(StandardCharsets.UTF_8); }
}
