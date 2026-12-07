package dev.temporalwork.worker;

import dev.temporalwork.shared.WorkflowInput;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.temporal.client.WorkflowOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static dev.temporalwork.plugin.JsonValues.JSON;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class MailReleaseIT {
    @TempDir
    Path directory;

    @Test
    void deliversMessageWithLoadedSmtpProvider() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            server.setSoTimeout(5_000);
            Release release = prepare(server.getLocalPort());
            CompletableFuture<String> delivered = CompletableFuture.supplyAsync(() -> receive(server));

            ObjectNode result = run(release);
            assertTrue(result.path("success").asBoolean());
            assertEquals("OK", result.at("/results/SendMessage/status").asText());
            assertFalse(result.at("/results/SendMessage").has("message_file"));
            String message = delivered.get(5, TimeUnit.SECONDS);
            assertTrue(message.contains("Subject: SMTP test"));
            assertTrue(message.contains("From an SMTP Activity"));
            assertTrue(message.contains(result.at("/data/message_id").asText()));
        }
    }

    @Test
    void savesEmlWhenSmtpIsUnavailable() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            server.setSoTimeout(5_000);
            Release release = prepare(server.getLocalPort());
            CompletableFuture<Void> rejected = CompletableFuture.runAsync(() -> reject(server));

            ObjectNode result = run(release);
            rejected.get(5, TimeUnit.SECONDS);
            assertTrue(result.path("success").asBoolean());
            assertEquals("SAVED", result.at("/results/SendMessage/status").asText());
            var file = result.at("/results/SendMessage/message_file");
            String id = file.path("id").asText();
            assertTrue(id.endsWith(".eml"));
            String configured = System.getenv("TEMPORAL_ARTIFACT_DIR");
            Path root = configured == null || configured.isBlank() ? directory.resolve("artifacts") : Path.of(configured);
            String text = Files.readString(root.resolve(result.at("/context/run_id").asText()).resolve(id));
            assertTrue(text.contains("Subject: SMTP test"));
            assertTrue(text.contains("From an SMTP Activity"));
        }
    }

    @Test
    void resolvesStructuredMessageAndAddressOverrides() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5_000);
            Release release = prepare(server.getLocalPort(), """
                    message:
                      from: inline@example.invalid
                      to: [first@example.invalid, second@example.invalid]
                      subject: "Policy {{ctx.policy_id}}"
                      text: ctx.body
                    """.indent(4).stripTrailing());
            var delivered = CompletableFuture.supplyAsync(() -> receive(server));
            assertTrue(run(release).path("success").asBoolean());
            String message = delivered.get(5, TimeUnit.SECONDS);
            assertTrue(message.contains("Subject: Policy P-123"), message);
            assertTrue(message.contains("From: inline@example.invalid"), message);
            assertTrue(message.contains("first@example.invalid"), message);
            assertTrue(message.contains("second@example.invalid"), message);
            assertTrue(message.contains("From an SMTP Activity"), message);
        }
    }

    @Test
    void keepsSmtpInOperationAndResolvesMessageFromStepInput() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5_000);
            Release legacy = prepare(server.getLocalPort());
            Path manifest = directory.resolve("release.yaml");
            String definition = Files.readString(manifest)
                    .replace("    connection: test\n    message-transform: message.jslt",
                            "    transport: {delivery: smtp, host: 127.0.0.1, security: none, port: "
                                    + server.getLocalPort() + "}");
            assertFalse(definition.contains("    connection: test"));
            Files.writeString(manifest, definition);
            Path scenario = legacy.scenario();
            Files.writeString(scenario, Files.readString(scenario).replace("      output: message_id", """
                          config:
                            message:
                              from: ctx.sender
                              to: [receive@example.invalid]
                              subject: "Policy {{ctx.policy_id}}"
                              text: ctx.body
                          output: message_id""".indent(6).stripTrailing()));
            var delivered = CompletableFuture.supplyAsync(() -> receive(server));
            assertTrue(run(Release.read(manifest)).path("success").asBoolean());
            String message = delivered.get(5, TimeUnit.SECONDS);
            assertTrue(message.contains("Subject: Policy P-123"), message);
            assertTrue(message.contains("From: step@example.invalid"), message);
            assertTrue(message.contains("To: receive@example.invalid"), message);
        }
    }

    private static ObjectNode run(Release release) throws Exception {
        try (PluginRegistry registry = PluginRegistry.open(release, System.getProperty("release.version"));
             TestWorkflowEnvironment temporal = TestWorkflowEnvironment.newInstance()) {
            WorkerHost.register(temporal.newWorker(release.queue()), registry, null);
            temporal.start();
            WorkflowInput input = release.compile(JSON.objectNode().put("sender", "step@example.invalid").put("policy_id", "P-123").put("body", "From an SMTP Activity"));
            YamlWorkflow workflow = temporal.getWorkflowClient().newWorkflowStub(YamlWorkflow.class,
                    WorkflowOptions.newBuilder().setTaskQueue(release.queue()).setWorkflowId("smtp-test").build());
            return workflow.run(input);
        }
    }

    private static void reject(ServerSocket server) {
        try (Socket socket = server.accept();
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {
            reply(writer, "421 service not available");
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private Release prepare(int port) throws Exception {
        return prepare(port, "    message-transform: message.jslt");
    }

    private Release prepare(int port, String messageConfiguration) throws Exception {
        String version = System.getProperty("release.version");
        String jarName = "activity-mail-" + version + ".jar";
        Path plugin = Files.copy(Path.of("..", "activity-mail", "build", "libs", jarName), directory.resolve(jarName));
        Files.writeString(directory.resolve("message.jslt"), """
                {"subject": "SMTP test", "text": .body}
                """);
        Files.writeString(directory.resolve("scenario.yaml"), """
                activities:
                  SendMessage: { timeout: 10, retries: 1 }
                pipeline:
                  steps:
                    - activity: SendMessage
                      output: message_id
                """);
        Path manifest = Files.writeString(directory.resolve("release.yaml"), """
                task-queue: smtp-test
                scenario: scenario.yaml
                plugins:
                  - {id: activity-mail, version: "%s", jar: "%s", sha256: "%s"}
                bindings: {SendMessage: mail.test@1}
                catalog:
                  mail.test@1:
                    plugin: activity-mail
                    kind: mail
                    connection: test
                %s
                connections:
                  test:
                    delivery: smtp
                    security: none
                    host: 127.0.0.1
                    port: %s
                    from: test@example.invalid
                    to: receive@example.invalid
                """.formatted(version, jarName, PluginRegistry.digest(plugin), messageConfiguration, port));
        return Release.read(manifest);
    }

    private static String receive(ServerSocket server) {
        try (Socket socket = server.accept();
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
             BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {
            socket.setSoTimeout(5_000);
            reply(writer, "220 local.example.invalid SMTP ready");
            StringBuilder message = new StringBuilder();
            for (String line; (line = reader.readLine()) != null;) {
                if (line.equals("DATA")) {
                    reply(writer, "354 end with a dot");
                    while ((line = reader.readLine()) != null && !line.equals(".")) {
                        message.append(line).append('\n');
                    }
                    reply(writer, "250 accepted");
                } else if (line.equals("QUIT")) {
                    reply(writer, "221 closing");
                    return message.toString();
                } else {
                    reply(writer, "250 OK");
                }
            }
            return message.toString();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static void reply(BufferedWriter writer, String line) throws IOException {
        writer.write(line + "\r\n");
        writer.flush();
    }
}
