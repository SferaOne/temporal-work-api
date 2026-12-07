package dev.temporalwork.shared;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import static dev.temporalwork.plugin.JsonValues.JSON;

public record WorkflowInput(
        @JsonProperty("context_params") ObjectNode contextParams,
        @JsonProperty("steps") ArrayNode steps,
        @JsonProperty("activity_configs") ObjectNode activityConfigs,
        @JsonProperty("is_waiter") boolean waiter,
        @JsonProperty("subflows") ObjectNode subflows,
        @JsonProperty("local_scenario") @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean localScenario) {
    public WorkflowInput(ObjectNode contextParams, ArrayNode steps, ObjectNode activityConfigs,
                         boolean waiter, ObjectNode subflows) {
        this(contextParams, steps, activityConfigs, waiter, subflows, false);
    }

    public WorkflowInput {
        contextParams = contextParams == null ? JSON.objectNode() : contextParams;
        steps = steps == null ? JSON.arrayNode() : steps;
        activityConfigs = activityConfigs == null ? JSON.objectNode() : activityConfigs;
        subflows = subflows == null ? JSON.objectNode() : subflows;
    }
}
