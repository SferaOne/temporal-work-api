package dev.temporalwork.worker;

import dev.temporalwork.shared.Documents;
import dev.temporalwork.shared.ScenarioBundle;
import dev.temporalwork.shared.ScenarioCompiler;
import dev.temporalwork.shared.WorkflowInput;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.client.WorkflowStub;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceConfigurationError;
import java.util.concurrent.CountDownLatch;

import static dev.temporalwork.plugin.JsonValues.JSON;

public final class Main {
    private static final String VERSION = Objects.requireNonNullElse(
            Main.class.getPackage().getImplementationVersion(), "0.1.0");
    private static final String USAGE = """
            Usage:
              worker   [release.yaml|scenario.zip] [--http-port <port|off>]
              validate <release.yaml|worker-package.zip>
              activities <scenario.yaml>
              compile  <scenario.yaml> [context.json]
              start    <release.yaml> <workflow-id> [context.json]
              progress <release.yaml> <workflow-id>
              result   <release.yaml> <workflow-id>
              signal   <release.yaml> <workflow-id> <signal-name> [payload.json]

            Option:
              --log-level <info|debug|error>   Log to stderr (default: info)
              --http-port <port|off>           Worker REST port (default: OS-assigned)
            """;

    private Main() {}

    public static void main(String[] arguments) {
        try {
            run(configureLogging(arguments));
        } catch (Exception | LinkageError | ServiceConfigurationError failure) {
            Logger logger = LoggerFactory.getLogger(Main.class);
            if (logger.isDebugEnabled()) {
                logger.error("Command failed", failure);
            } else {
                logger.error("Command failed: {}", failure.toString());
            }
            System.exit(1);
        }
    }

    private static String[] configureLogging(String[] arguments) {
        List<String> positional = new ArrayList<>(arguments.length);
        String level = null;
        String port = null;
        for (int index = 0; index < arguments.length; index++) {
            String argument = arguments[index];
            if (argument.equals("--http-port")) {
                if (port != null || index + 1 == arguments.length) {
                    throw new IllegalArgumentException("Use --http-port once with a port or off");
                }
                port = arguments[++index];
                if (!port.equals("off") && (!port.matches("[0-9]{1,5}") || Integer.parseInt(port) > 65535)) {
                    throw new IllegalArgumentException("Invalid HTTP port");
                }
                continue;
            }
            if (!argument.equals("--log-level")) {
                positional.add(argument);
                continue;
            }
            if (level != null || index + 1 == arguments.length) {
                throw new IllegalArgumentException("Use --log-level once with info, debug or error");
            }
            level = arguments[++index].toLowerCase(Locale.ROOT);
            if (!List.of("info", "debug", "error").contains(level)) {
                throw new IllegalArgumentException("Supported log levels: info, debug, error");
            }
        }
        if (level != null) {
            System.setProperty("worker.log.level", level);
            System.setProperty("worker.log.root", level.equals("debug") ? "info" : level);
        }
        if (port != null) System.setProperty("worker.http.port", port);
        return positional.toArray(String[]::new);
    }

    private static void run(String[] args) throws Exception {
        if (args.length == 0 || args[0].equals("--help")) {
            System.out.print(USAGE);
            return;
        }
        switch (args[0]) {
            case "worker" -> {
                requireCount(args, 1, 2);
                runWorker(args.length == 2 ? args[1] : null);
            }
            case "validate" -> {
                requireCount(args, 2, 2);
                Path path = Path.of(args[1]);
                if (path.toString().toLowerCase(Locale.ROOT).endsWith(".zip")) {
                    validatePackage(path);
                } else {
                    validateRelease(Release.read(path), false);
                }
            }
            case "activities" -> {
                requireCount(args, 2, 2);
                var pipeline = Documents.readYaml(Path.of(args[1])).path("pipeline");
                var steps = dev.temporalwork.plugin.JsonValues.array(pipeline.path("steps"), "pipeline.steps");
                ScenarioCompiler.checkControlFlow(steps);
                print(ScenarioCompiler.usedActivities(steps));
            }
            case "compile" -> {
                requireCount(args, 2, 3);
                print(ScenarioCompiler.compile(Path.of(args[1]), context(args, 2), JSON.objectNode()));
            }
            case "start" -> {
                requireCount(args, 3, 4);
                Release release = Release.read(Path.of(args[1]));
                WorkflowInput input = release.compileForStart(context(args, 3));
                try (TemporalEndpoint temporal = TemporalEndpoint.connect(release)) {
                    WorkflowExecution execution = temporal.startWorkflow(release.queue(), args[2], input);
                    print(JSON.objectNode().put("workflow_id", execution.getWorkflowId())
                            .put("run_id", execution.getRunId()));
                }
            }
            case "progress", "result", "signal" -> runAgainstExecution(args);
            default -> throw new IllegalArgumentException(USAGE);
        }
    }

    private static void validatePackage(Path path) throws Exception {
        if (Files.size(path) > ScenarioBundle.SOURCE_LIMIT) {
            throw new IllegalArgumentException("Scenario ZIP exceeds size limit");
        }
        String library = System.getenv().getOrDefault("WORKER_ACTIVITY_LIBRARY", "");
        var catalog = RemoteActivityCatalog.configured(System.getenv().getOrDefault("WORKER_ACTIVITY_CATALOG_URL", ""),
                System.getenv().getOrDefault("WORKER_ACTIVITY_CATALOG_LOCK", ""));
        Path root = Files.createTempDirectory("validate-worker-package-");
        try {
            var release = ScenarioImport.prepare(root, ScenarioImport.readPackage(Files.readAllBytes(path)), null,
                    library.isBlank() ? null : Path.of(library).toAbsolutePath().normalize(), null, catalog);
            validateRelease(release, true);
        } finally {
            ScenarioBundle.purge(root);
        }
    }

    private static void validateRelease(Release release, boolean validationOnly) throws Exception {
        if (release.scenario() != null) release.compile(JSON.objectNode());
        try (PluginRegistry registry = WorkerHost.openActivities(release, VERSION, validationOnly)) {
            System.out.printf("Release valid. Queue %s, activities %s%n", release.queue(), registry.activityNames());
        }
    }

    private static void runWorker(String manifest) throws InterruptedException {
        String port = System.getProperty("worker.http.port", System.getenv().getOrDefault("WORKER_HTTP_PORT", "0"));
        var application = new SpringApplication(WorkerApplication.class);
        boolean http = !port.equals("off");
        var properties = new HashMap<String, Object>(Map.of(
                "spring.main.banner-mode", "off", "server.shutdown", "graceful", "spring.lifecycle.timeout-per-shutdown-phase", "45s",
                "worker.version", VERSION));
        if (manifest != null) properties.put("worker.manifest", manifest);
        if (http) properties.put("server.port", port);
        else application.setWebApplicationType(WebApplicationType.NONE);
        application.setDefaultProperties(properties);
        try {
            application.run();
            if (!http) new CountDownLatch(1).await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        }
    }

    private static void runAgainstExecution(String[] args) throws Exception {
        boolean signal = args[0].equals("signal");
        requireCount(args, signal ? 4 : 3, signal ? 5 : 3);
        try (TemporalEndpoint temporal = TemporalEndpoint.connect(Release.read(Path.of(args[1])))) {
            WorkflowStub stub = temporal.client().newUntypedWorkflowStub(args[2]);
            switch (args[0]) {
                case "progress" -> print(stub.query("get_progress", JsonNode.class));
                case "result" -> print(stub.getResult(JsonNode.class));
                case "signal" -> {
                    if (args.length == 5) {
                        stub.signal(args[3], Documents.JSON.readTree(Files.readString(Path.of(args[4]))));
                    } else {
                        stub.signal(args[3]);
                    }
                }
                default -> throw new IllegalArgumentException(USAGE);
            }
        }
    }

    private static ObjectNode context(String[] args, int position) throws Exception {
        return args.length > position ? Documents.readJson(Path.of(args[position])) : JSON.objectNode();
    }

    private static void print(Object object) throws Exception {
        System.out.println(Documents.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(object));
    }

    private static void requireCount(String[] args, int minimum, int maximum) {
        if (args.length < minimum || args.length > maximum) {
            throw new IllegalArgumentException(USAGE);
        }
    }
}
