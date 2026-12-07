package dev.temporalwork.worker;

import dev.temporalwork.shared.Telemetry;

import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.PermanentActivityException;
import io.opentelemetry.api.trace.StatusCode;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInfo;
import io.temporal.activity.DynamicActivity;
import io.temporal.common.converter.EncodedValues;
import io.temporal.failure.ApplicationFailure;

final class PluginActivities implements DynamicActivity {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(PluginActivities.class);
    private final PluginRegistry registry;

    PluginActivities(PluginRegistry registry) {
        this.registry = registry;
    }

    @Override
    public Object execute(EncodedValues args) {
        ActivityInfo info = Activity.getExecutionContext().getInfo();
        String name = info.getActivityType();
        var span = Telemetry.activity(name).setAttribute("temporal.workflow.id", info.getWorkflowId())
                .setAttribute("temporal.run.id",info.getRunId()).setAttribute("temporal.activity.id",info.getActivityId())
                .setAttribute("temporal.task_queue",info.getActivityTaskQueue()).setAttribute("temporal.attempt",info.getAttempt());
        try (var ignored = span.makeCurrent()) {
            LOG.debug("Activity {} workflow_id={} run_id={} activity_id={} attempt={}",
                    name,info.getWorkflowId(),info.getRunId(),info.getActivityId(),info.getAttempt());
            return execute(args, info, name);
        } catch (RuntimeException | Error failure) {
            span.setStatus(StatusCode.ERROR);
            throw failure;
        } finally {
            span.end();
        }
    }

    private Object execute(EncodedValues args, ActivityInfo info, String name) {
        ActivityHandler handler = registry.handler(name);
        if (handler == null) {
            throw ApplicationFailure.newNonRetryableFailure("No activity binding for " + name, "UnknownActivity");
        }
        try {
            ObjectNode context = args.get(0, ObjectNode.class);
            ObjectNode config = null;
            if (args.getSize() > 1) {
                if (args.getSize() != 2 || !handler.acceptsRequestConfig()) {
                    throw new IllegalArgumentException(name + " does not accept these Activity arguments");
                }
                config = args.get(1, ObjectNode.class);
            }
            return handler.execute(new ActivityRequest(context, info.getWorkflowId(), info.getRunId(),
                    info.getActivityId(), config));
        } catch (PermanentActivityException | IllegalArgumentException failure) {
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                    failure.getMessage(), "InvalidActivityInput", failure);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw Activity.wrap(failure);
        } catch (Exception failure) {
            throw Activity.wrap(failure);
        }
    }
}
