package dev.temporalwork.worker;

import dev.temporalwork.shared.WorkflowInput;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

@WorkflowInterface
public interface YamlWorkflow {
    String TYPE = "YamlConfiguredWorkflow";

    @WorkflowMethod(name = TYPE)
    ObjectNode run(WorkflowInput input);

    @QueryMethod(name = "get_progress")
    ObjectNode getProgress();
}
