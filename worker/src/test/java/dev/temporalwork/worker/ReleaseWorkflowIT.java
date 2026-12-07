package dev.temporalwork.worker;

import dev.temporalwork.shared.WorkflowInput;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import io.temporal.client.WorkflowOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static dev.temporalwork.plugin.JsonValues.JSON;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class ReleaseWorkflowIT {
    private static final String VERSION = System.getProperty("release.version");
    private static final Path EXAMPLES = Path.of("../examples");

    @TempDir
    Path releaseDirectory;

    @Test
    void executesHttpAndRemapFromSeparatePluginJars() throws Exception {
        AtomicReference<String> requestPath = new AtomicReference<>();
        HttpServer http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        byte[] fixture = Files.readAllBytes(EXAMPLES.resolve("draft.json"));
        http.createContext("/", exchange -> {
            try (exchange) {
                requestPath.set(exchange.getRequestURI().getRawPath());
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, fixture.length);
                exchange.getResponseBody().write(fixture);
            }
        });
        http.start();
        try {
            Release release = Release.read(prepareRelease(http.getAddress().getPort()));
            WorkflowInput input = release.compile(JSON.objectNode().put("draft_id", "draft 1"));
            try (PluginRegistry registry = PluginRegistry.open(release, VERSION);
                 TestWorkflowEnvironment temporal = TestWorkflowEnvironment.newInstance()) {
                assertEquals(2, registry.activityNames().size());
                assertThrows(ClassNotFoundException.class,
                        () -> Class.forName("dev.temporalwork.http.HttpActivityProvider"));
                WorkerHost.register(temporal.newWorker(release.queue()), registry, null);
                temporal.start();
                YamlWorkflow workflow = temporal.getWorkflowClient().newWorkflowStub(YamlWorkflow.class,
                        WorkflowOptions.newBuilder().setTaskQueue(release.queue()).setWorkflowId("plugged-workflow")
                                .setWorkflowExecutionTimeout(Duration.ofMinutes(1)).build());
                ObjectNode result = workflow.run(input);
                assertTrue(result.path("success").asBoolean());
                assertEquals("/draft%201.json", requestPath.get());
                assertEquals("demo-policy", result.at("/data/policy_fields/policyId").asText());
                assertEquals(0, new BigDecimal("19.50").compareTo(
                        result.at("/data/policy_fields/premium").decimalValue()));
                assertEquals("plugged-workflow", result.at("/context/workflow_id").asText());
            }
        } finally {
            http.stop(0);
        }
    }

    @Test
    void rejectsJarWhenReleaseChecksumDoesNotMatch() throws Exception {
        Path release = prepareRelease(8990);
        Path jar = releaseDirectory.resolve("plugins/activity-http-0.1.0.jar");
        Files.writeString(jar, "unexpected content");
        Exception error = assertThrows(IllegalArgumentException.class,
                () -> PluginRegistry.open(Release.read(release), VERSION));
        assertTrue(error.getMessage().contains("SHA-256"));
    }

    private Path prepareRelease(int port) throws Exception {
        Path plugins = Files.createDirectory(releaseDirectory.resolve("plugins"));
        Path http = stagePlugin(plugins, "activity-http");
        Path remap = stagePlugin(plugins, "activity-remap");
        Files.copy(EXAMPLES.resolve("scenario.yaml"), releaseDirectory.resolve("scenario.yaml"));
        String yaml = Files.readString(EXAMPLES.resolve("release-template.yaml"))
                .replace("@HTTP_SHA256@", PluginRegistry.digest(http))
                .replace("@REMAP_SHA256@", PluginRegistry.digest(remap))
                .replace("127.0.0.1:8990", "127.0.0.1:" + port);
        return Files.writeString(releaseDirectory.resolve("release.yaml"), yaml);
    }

    private static Path stagePlugin(Path plugins, String module) throws Exception {
        String artifact = module + "-" + VERSION + ".jar";
        return Files.copy(Path.of("..", module, "build", "libs", artifact), plugins.resolve(artifact));
    }
}
