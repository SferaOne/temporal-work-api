package dev.temporalwork.worker;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.shared.WorkflowInput;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.workflowservice.v1.GetSystemInfoRequest;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import io.temporal.worker.WorkerOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static dev.temporalwork.plugin.JsonValues.JSON;

final class WorkerHost implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerHost.class);
    final Release release;
    final String scenarioSource;
    private final WorkflowInput scenario;
    private final PluginRegistry registry;
    private final TemporalEndpoint temporal;
    private final WorkerFactory factory;

    private WorkerHost(Release release, String scenarioSource, WorkflowInput scenario, PluginRegistry registry,
                       TemporalEndpoint temporal, WorkerFactory factory) {
        this.release = release;
        this.scenarioSource = scenarioSource;
        this.scenario = scenario;
        this.registry = registry;
        this.temporal = temporal;
        this.factory = factory;
    }

    static void register(Worker worker, PluginRegistry registry, WorkflowInput installed) {
        if (installed == null) {
            worker.registerWorkflowImplementationTypes(YamlWorkflowImpl.class);
        } else {
            worker.registerWorkflowImplementationFactory(YamlWorkflow.class, () -> new YamlWorkflowImpl(installed));
        }
        worker.registerActivitiesImplementations(new PluginActivities(registry));
    }

    static WorkerHost start(Path manifest, String version) throws Exception {
        return start(Release.read(manifest), version);
    }

    static WorkerHost start(Release release, String version) throws Exception {
        String scenarioSource = null;
        WorkflowInput scenario = null;
        if (release.scenario() != null) {
            scenario = release.compile(JSON.objectNode());
            scenarioSource = Files.readString(release.scenario());
        }
        PluginRegistry registry = openActivities(release, version);
        TemporalEndpoint temporal = null;
        WorkerFactory factory = null;
        try {
            temporal = TemporalEndpoint.connect(release);
            factory = WorkerFactory.newInstance(temporal.client());
            register(factory.newWorker(release.queue(), WorkerOptions.newBuilder()
                    .setMaxConcurrentActivityExecutionSize(16).build()), registry,
                    release.packageChildQueues() == null ? null : scenario);
            factory.start();
            LOG.info("Worker started namespace={} task_queue={} scenario={} activities={}", release.namespace(),
                    release.queue(), release.scenario(), registry.activityNames());
            return new WorkerHost(release, scenarioSource, scenario, registry, temporal, factory);
        } catch (Exception | LinkageError failure) {
            if (factory != null) factory.shutdownNow();
            if (temporal != null) temporal.close();
            registry.close();
            throw failure;
        }
    }

    static PluginRegistry openActivities(Release release, String version) throws Exception {
        return openActivities(release, version, false);
    }

    static PluginRegistry openActivities(Release release, String version, boolean validationOnly) throws Exception {
        if (release.startContextSchema() != null) new ReleaseServices(release).requireSchema(release.startContextSchema());
        return PluginRegistry.open(release, version, validationOnly);
    }

    List<String> activities() { return registry.activityNames(); }

    com.fasterxml.jackson.databind.JsonNode destinationStatus(String activity) throws Exception {
        var handler = registry.handler(activity);
        return handler == null ? null : handler.destinationStatus();
    }

    WorkflowExecution startWorkflow(String id, ObjectNode context) {
        if (scenario == null) throw new IllegalStateException("No scenario loaded");
        release.validateStartContext(context);
        var input = new WorkflowInput(context, scenario.steps(), scenario.activityConfigs(), scenario.waiter(), scenario.subflows());
        return temporal.startWorkflow(release.queue(), id, input);
    }

    boolean ready() {
        try {
            temporal.service().blockingStub().withDeadlineAfter(1200, TimeUnit.MILLISECONDS)
                    .getSystemInfo(GetSystemInfoRequest.getDefaultInstance());
            return !factory.isShutdown();
        } catch (RuntimeException failure) {
            return false;
        }
    }

    @Override public void close() throws Exception {
        LOG.info("Stopping worker task_queue={}", release.queue());
        try {
            factory.shutdown();
            factory.awaitTermination(30, TimeUnit.SECONDS);
            if (!factory.isTerminated()) {
                factory.shutdownNow();
                factory.awaitTermination(5, TimeUnit.SECONDS);
            }
        } finally {
            try { temporal.close(); } finally { registry.close(); }
        }
    }
}
