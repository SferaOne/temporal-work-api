package dev.temporalwork.worker;

import com.fasterxml.jackson.databind.JsonNode;
import dev.temporalwork.shared.Documents;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.protobuf.services.HealthStatusManager;
import io.temporal.api.workflowservice.v1.WorkflowServiceGrpc;
import io.temporal.internal.testservice.TestServicesStarter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.context.WebServerApplicationContext;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(45)
class ScenarioImportIT {
    private static final String VERSION = System.getProperty("release.version");
    private static final String IMPORT = "/api/v1/scenario/import";
    private static final String CHILD = """
            pipeline:
              name: MapValue
              steps:
                - activity: MapValue
                  output: value
            """;
    private static final String OPERATION = """
            map-value@2:
              plugin: activity-remap
              kind: remap
              source-schema: Input
              target-schema: Output
              fields:
                /value: /value
            """;
    private static final String SCHEMAS = """
            Input:
              type: object
              required: [value]
            Output: {type: object}
            """;
    private static final String BINDINGS = "MapValue: map-value@2\n";

    @TempDir Path libraryRoot;

    @Test
    void loadsEditorZipAndDispatchesActivityUsedOnlyByChild() throws Exception {
        String root = """
                start-context-schema: Input
                workflows:
                  map:
                    scenario: child.yml
                    task-queue: original-child-queue
                pipeline:
                  name: Root
                  steps:
                    - type: subflow
                      name: mapping
                      workflow: map
                      input: {value: ctx.value, data: ctx.data}
                      output: {mapped: data.value}
                """;
        byte[] zip = zip(Map.of(
                "flows/root.yaml", bytes(root),
                "flows/child.yml", bytes(CHILD),
                "java-catalog.yaml", bytes(OPERATION),
                "java-schemas.yaml", bytes(SCHEMAS),
                "bindings.yaml", bytes(BINDINGS)));
        withService(false, (url, temporal) -> {
            assertEquals(503, get(url, "/health/ready").statusCode());
            assertEquals(401, post(url, IMPORT, "application/zip", zip, false).statusCode());
            assertEquals(400, post(url, IMPORT, "application/zip", zip, true).statusCode());

            byte[] noPlugin = zip(Map.of(
                    "child.yml", bytes(CHILD), "java-catalog.yaml", bytes("MapValue: {plugin: unknown, kind: remap}")));
            var rejected = post(url, IMPORT + "?entry=child.yml", "application/zip", noPlugin, true);
            assertEquals(400, rejected.statusCode(), rejected.body());
            assertTrue(rejected.body().contains("missing from the activity library"));
            assertEquals("EMPTY", json(get(url, "/info")).path("state").asText());

            var imported = post(url, IMPORT + "?entry=flows/root.yaml&task_queue=editor-import", "application/zip", zip, true);
            assertEquals(201, imported.statusCode(), imported.body());
            assertEquals("editor-import", json(imported).path("task_queue").asText());
            assertEquals(200, get(url, "/health/ready").statusCode());
            assertEquals("[\"MapValue\"]", get(url, "/api/v1/activities").body());
            assertEquals(root, get(url, "/api/v1/scenario").body());
            assertEquals(409, post(url, IMPORT + "?entry=flows/root.yaml", "application/zip", zip, true).statusCode());
            assertEquals(400, post(url, "/api/v1/workflows", "application/json",
                    bytes("{\"workflow_id\":\"invalid\",\"context\":{}}"), true).statusCode());

            String workflows = "/api/v1/workflows";
            assertEquals(401, post(url, workflows, "application/json", bytes("{"), false).statusCode());
            var invalidJson = post(url, workflows, "application/json", bytes("{"), true);
            assertEquals(400, invalidJson.statusCode());
            assertEquals("Invalid workflow request JSON", json(invalidJson).path("error").asText());
            assertEquals(400, post(url, workflows, "application/json",
                    bytes("{\"workflow_id\":\"ignored\"} {}"), true).statusCode());
            assertEquals(400, post(url, workflows, "application/json",
                    bytes("{\"workflow_id\":\"ignored\",\"unknown\":1}"), true).statusCode());
            var oversized = HttpRequest.newBuilder(URI.create(url + workflows))
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer import-test")
                    .POST(HttpRequest.BodyPublishers.ofInputStream(() ->
                            new java.io.ByteArrayInputStream(bytes(" ".repeat(1024 * 1024 + 1)))))
                    .build();
            assertEquals(413, HttpClient.newHttpClient().send(oversized, HttpResponse.BodyHandlers.ofString()).statusCode());

            JsonNode result = startAndAwait(url, temporal, "editor-zip");
            assertTrue(result.path("success").asBoolean(), result.toString());
            assertEquals("imported", result.at("/data/mapped").asText());
        });
    }

    @Test
    void resolvesStandaloneYamlUsingLibraryCatalogAndDefaults() throws Exception {
        withService(true, (url, temporal) -> {
            var imported = post(url, IMPORT, "application/yaml", bytes(CHILD), true);
            assertEquals(201, imported.statusCode(), imported.body());
            assertEquals("library-queue", json(imported).path("task_queue").asText());
            JsonNode result = startAndAwait(url, temporal, "editor-yaml");
            assertTrue(result.path("success").asBoolean(), result.toString());
            assertEquals("imported", result.at("/data/value").asText());
        });
    }

    @Test
    void runsParentAndChildFromSeparateScenarioPackages() throws Exception {
        String parent = """
                workflows:
                  map: {scenario: child.yml, task-queue: old-queue}
                pipeline:
                  name: Root
                  steps:
                    - type: subflow
                      name: mapping
                      workflow: map
                      input: {value: ctx.value, data: ctx.data}
                      output: {mapped: data.value}
                """;
        byte[] parentZip = zip(Map.of(
                "parent.yaml", bytes(parent),
                "worker-package.json", bytes("""
                        {"format":"temporal-work-scenario-1","entry":"parent.yaml","task-queue":"parent-package",
                         "child-queues":{"map":"child-package"}}
                        """)));
        byte[] childZip = zip(Map.of(
                "child.yml", bytes(CHILD),
                "worker-package.json", bytes("""
                        {"format":"temporal-work-scenario-1","entry":"child.yml","task-queue":"child-package"}
                        """),
                "java-catalog.yaml", bytes(OPERATION),
                "java-schemas.yaml", bytes(SCHEMAS),
                "bindings.yaml", bytes(BINDINGS)));
        withService(false, (url, runtime) -> {
            Path child = Files.write(libraryRoot.resolve("child.zip"), childZip);
            try (var childRuntime = new WorkerRuntime(VERSION, libraryRoot.resolve("library.yaml").toString(), "", libraryRoot, Set.of(), null)) {
                childRuntime.start(child);
                assertEquals("child-package", childRuntime.current().release.queue());
                assertEquals(java.util.List.of("MapValue"), childRuntime.current().activities());
                var imported = post(url, IMPORT, "application/zip", parentZip, true);
                assertEquals(201, imported.statusCode(), imported.body());
                assertEquals("parent-package", json(imported).path("task_queue").asText());
                assertEquals("[]", get(url, "/api/v1/activities").body());
                JsonNode result = startAndAwait(url, runtime, "separate-packages");
                assertTrue(result.path("success").asBoolean(), result.toString());
                assertEquals("imported", result.at("/data/mapped").asText());
            }
        });
    }

    @Test
    void persistsOnlyAcceptedPinnedPackagesAndReloadsTheSameDigest() throws Exception {
        withService(false, (url, runtime) -> {
            Path library = libraryRoot.resolve("library.yaml");
            Path state = libraryRoot.resolve("installed");
            String checksum = PluginRegistry.digest(libraryRoot.resolve("remap.jar"));
            byte[] good = pinnedPackage(checksum);
            String digest;
            try (var first = new WorkerRuntime(VERSION, library.toString(), "", libraryRoot, Set.of(), null, state)) {
                assertThrows(IllegalArgumentException.class, () -> first.installPackage(pinnedPackage("f".repeat(64))));
                assertNull(first.current());
                assertFalse(Files.exists(state.resolve("installed.zip")));
                first.installPackage(good);
                digest = first.packageSha256();
                assertEquals(PluginRegistry.digest(state.resolve("installed.zip")), digest);
                first.installPackage(good);
                assertEquals(digest, first.packageSha256());
            }
            try (var restored = new WorkerRuntime(VERSION, library.toString(), "", libraryRoot, Set.of(), null, state)) {
                restored.restorePackage();
                assertTrue(restored.current().ready());
                assertEquals(digest, restored.packageSha256());
                assertEquals(java.util.List.of("MapValue"), restored.current().activities());
            }
        });
    }

    private static byte[] pinnedPackage(String checksum) throws IOException {
        return zip(Map.of(
                "child.yml", bytes(CHILD),
                "worker-package.json", bytes("""
                        {"format":"temporal-work-scenario-2","entry":"child.yml","task-queue":"pinned-package",
                         "plugins":{"activity-remap":{"version":"%s","sha256":"%s"}}}
                        """.formatted(VERSION, checksum)),
                "java-catalog.yaml", bytes(OPERATION),
                "java-schemas.yaml", bytes(SCHEMAS),
                "bindings.yaml", bytes(BINDINGS)));
    }

    private static byte[] zip(Map<String, byte[]> files) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var zip = new ZipOutputStream(bytes, StandardCharsets.UTF_8)) {
            for (var entry : files.entrySet()) {
                zip.putNextEntry(new ZipEntry(entry.getKey()));
                zip.write(entry.getValue());
                zip.closeEntry();
            }
        }
        return bytes.toByteArray();
    }

    private void withService(boolean standalone, ServiceCheck check) throws Exception {
        try (var services = new TestServicesStarter(true, 0)) {
            var builder = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0));
            services.getServices().forEach(builder::addService);
            var health = new HealthStatusManager();
            health.setStatus(WorkflowServiceGrpc.SERVICE_NAME, ServingStatus.SERVING);
            builder.addService(health.getHealthService());
            var server = builder.build().start();
            try {
                String target = "127.0.0.1:" + server.getPort();
                Path library = writeLibrary(target, standalone);
                try (var app = new SpringApplicationBuilder(WorkerApplication.class).properties(Map.of(
                        "server.port", "0", "server.address", "127.0.0.1", "spring.main.banner-mode", "off",
                        "worker.version", VERSION, "worker.activity.library", library.toString(),
                        "worker.load.token", "import-test")).run()) {
                    int port = ((WebServerApplicationContext) app).getWebServer().getPort();
                    check.run("http://127.0.0.1:" + port, app.getBean(WorkerRuntime.class));
                }
            } finally {
                server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    private Path writeLibrary(String target, boolean standalone) throws Exception {
        Path jar = Path.of("..", "activity-remap", "build", "libs", "activity-remap-" + VERSION + ".jar");
        Files.copy(jar, libraryRoot.resolve("remap.jar"));
        String library = """
                target: %s
                task-queue: library-queue
                plugins:
                  activity-remap: {version: "%s", jar: remap.jar, sha256: "%s"}
                  unused: {version: "0.1.0", jar: missing.jar}
                """.formatted(target, VERSION, PluginRegistry.digest(jar));
        if (standalone) {
            Files.writeString(libraryRoot.resolve("catalog.yaml"), OPERATION);
            Files.writeString(libraryRoot.resolve("schemas.yaml"), SCHEMAS);
            library += "catalog-file: catalog.yaml\nschemas-file: schemas.yaml\nbindings:\n  " + BINDINGS;
        }
        return Files.writeString(libraryRoot.resolve("library.yaml"), library);
    }

    private static JsonNode startAndAwait(String url, WorkerRuntime runtime, String workflowId) throws Exception {
        var response = post(url, "/api/v1/workflows", "application/json",
                bytes("{\"workflow_id\":\"" + workflowId + "\",\"context\":{\"value\":\"imported\",\"data\":{\"value\":\"imported\"}}}"), true);
        assertEquals(202, response.statusCode(), response.body());
        String runId = json(response).path("run_id").asText();
        assertFalse(runId.isBlank());
        try (var client = TemporalEndpoint.connect(runtime.current().release)) {
            return client.client().newUntypedWorkflowStub(workflowId).getResult(10, TimeUnit.SECONDS, JsonNode.class);
        }
    }

    private static HttpResponse<String> get(String url, String path) throws Exception {
        return send(HttpRequest.newBuilder(URI.create(url + path)).header("Authorization", "Bearer import-test").GET());
    }

    private static HttpResponse<String> post(String url, String path, String contentType, byte[] body, boolean authorized)
            throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url + path)).header("Content-Type", contentType)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        if (authorized) request.header("Authorization", "Bearer import-test");
        return send(request);
    }

    private static HttpResponse<String> send(HttpRequest.Builder request) throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request.timeout(Duration.ofSeconds(15)).build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    private static JsonNode json(HttpResponse<String> response) throws Exception {
        return Documents.JSON.readTree(response.body());
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    @FunctionalInterface
    private interface ServiceCheck {
        void run(String url, WorkerRuntime runtime) throws Exception;
    }
}
