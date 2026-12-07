package dev.temporalwork.worker;

import dev.temporalwork.shared.WorkflowInput;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.client.WorkflowOptions;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

record TemporalEndpoint(WorkflowServiceStubs service, WorkflowClient client) implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(TemporalEndpoint.class);

    static TemporalEndpoint connect(Release release) {
        LOG.info("Connecting to Temporal at {} (namespace {})", release.target(), release.namespace());
        WorkflowServiceStubs service = WorkflowServiceStubs.newServiceStubs(
                WorkflowServiceStubsOptions.newBuilder().setTarget(release.target()).build());
        try {
            service.connect(Duration.ofSeconds(10));
            WorkflowClient client = WorkflowClient.newInstance(service,
                    WorkflowClientOptions.newBuilder().setNamespace(release.namespace()).build());
            return new TemporalEndpoint(service, client);
        } catch (RuntimeException failure) {
            service.shutdownNow();
            throw new IllegalStateException("Cannot connect to Temporal at " + release.target()
                    + " (namespace " + release.namespace() + "): " + failure.getMessage(), failure);
        }
    }

    WorkflowExecution startWorkflow(String queue, String workflowId, WorkflowInput input) {
        return client.newUntypedWorkflowStub(YamlWorkflow.TYPE,
                WorkflowOptions.newBuilder().setWorkflowId(workflowId).setTaskQueue(queue).build()).start(input);
    }

    @Override
    public void close() {
        service.shutdownNow();
    }
}
