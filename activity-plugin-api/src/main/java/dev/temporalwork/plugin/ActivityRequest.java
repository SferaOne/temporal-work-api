package dev.temporalwork.plugin;

import com.fasterxml.jackson.databind.node.ObjectNode;

public record ActivityRequest(ObjectNode context, String workflowId, String runId, String activityId,
                              ObjectNode config) {
    public ActivityRequest(ObjectNode context, String workflowId, String runId, String activityId) {
        this(context, workflowId, runId, activityId, null);
    }

    /** Stable across retries of this scheduled activity. */
    public String eventId() {
        return runId + "/" + activityId;
    }
}
