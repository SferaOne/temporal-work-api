package dev.temporalwork.shared;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

import static dev.temporalwork.plugin.JsonValues.*;

public final class ScenarioCompiler {
    private ScenarioCompiler() {}

    public static WorkflowInput compile(Path path, ObjectNode context, ObjectNode queues) throws IOException {
        return compile(path, context, queues, JSON.objectNode());
    }

    public static WorkflowInput compile(Path path, ObjectNode context, ObjectNode queues, ObjectNode activityQueues)
            throws IOException {
        return compile(path.toRealPath(), context, queues, activityQueues, new LinkedHashSet<>(), null);
    }

    public static WorkflowInput compilePackage(Path path, ObjectNode context, ObjectNode childQueues) throws IOException {
        return compile(path.toRealPath(), context, JSON.objectNode(), JSON.objectNode(), new LinkedHashSet<>(), childQueues);
    }

    private static WorkflowInput compile(Path path, ObjectNode context, ObjectNode queues, ObjectNode activityQueues,
                                         Set<Path> stack, ObjectNode childQueues)
            throws IOException {
        if (!stack.add(path)) {
            throw new IllegalArgumentException("Circular subflow: " + stack + " -> " + path);
        }

        try {
            ObjectNode document = Documents.readYaml(path);
            ObjectNode pipeline = object(document.path("pipeline"), "pipeline");
            ArrayNode steps = array(pipeline.path("steps"), "pipeline.steps");
            ObjectNode conditions = optionalObject(document, "conditions");
            if (!conditions.isEmpty()) {
                resolveNamedConditions(steps, conditions);
            }
            checkControlFlow(steps);
            Set<String> used = usedActivities(steps);
            boolean waiter = false;
            for (JsonNode step : steps) {
                waiter |= "wait".equals(type(step));
            }

            ObjectNode options = JSON.objectNode();
            for (Map.Entry<String, JsonNode> activity : optionalObject(document, "activities").properties()) {
                ObjectNode config = object(activity.getValue(), "activities." + activity.getKey());
                ObjectNode definition = options.putObject(activity.getKey())
                        .put("timeout", integer(config, "timeout", 10, 1))
                        .put("retries", integer(config, "retries", 3, 0));
                if (config.has("config")) {
                    definition.set("config", optionalObject(config, "config"));
                }
            }
            for (String name : used) {
                if (activityQueues.has(name)) {
                    if (!options.has(name)) {
                        options.putObject(name);
                    }
                    ((ObjectNode) options.get(name)).put("task_queue", requiredText(activityQueues, name));
                }
            }

            ObjectNode subflows = JSON.objectNode();
            ObjectNode workflows = optionalObject(document, "workflows");
            for (Map.Entry<String, JsonNode> entry : workflows.properties()) {
                String name = entry.getKey();
                JsonNode definition = entry.getValue();
                if (childQueues != null) {
                    subflows.putObject(name).put("task_queue", requiredText(childQueues, name)).put("local_scenario", true);
                    continue;
                }
                String queue = requiredText(definition, "task-queue");
                Path childFile = path.getParent().resolve(requiredText(definition, "scenario")).toRealPath();
                WorkflowInput child = compile(childFile, JSON.objectNode(), queues, activityQueues, stack, null);
                ObjectNode compiled = subflows.putObject(name);
                compiled.put("task_queue", text(queues, queue, queue));
                compiled.set("steps", child.steps());
                compiled.set("activity_configs", child.activityConfigs());
                compiled.put("is_waiter", child.waiter());
                compiled.set("subflows", child.subflows());
            }
            checkSubflows(steps, subflows);
            return new WorkflowInput(context, steps, options, waiter, subflows);
        } finally {
            stack.remove(path);
        }
    }

    public static String type(JsonNode step) {
        return text(step, "type", "sequential");
    }

    public static Set<String> usedActivities(ArrayNode steps) {
        Set<String> activities = new LinkedHashSet<>();
        for (JsonNode value : steps) {
            ObjectNode step = object(value, "step");
            validateOutput(step);
            switch (type(step)) {
                case "sequential" -> activities.add(activityName(step));
                case "parallel" -> {
                    for (JsonNode activity : optionalArray(step, "activities")) {
                        validateOutput(activity);
                        activities.add(activityName(activity));
                    }
                }
                case "conditional" -> {
                    ArrayNode branches = optionalArray(step, "branches");
                    if (branches.isEmpty() && "on_failure".equals(step.path("condition").asText())
                            && step.has("activity")) {
                        activities.add(activityName(step));
                    }
                    for (JsonNode branch : branches) {
                        activities.addAll(usedActivities(optionalArray(branch, "steps")));
                    }
                    activities.addAll(usedActivities(optionalArray(optionalObject(step, "default"), "steps")));
                }
                case "subflow" -> {
                    requiredText(step, "workflow");
                    if (step.has("timeout") && DslExpressions.duration(requiredText(step, "timeout")).isZero()) {
                        throw new IllegalArgumentException("subflow timeout must be positive");
                    }
                    activities.addAll(usedActivities(optionalArray(optionalObject(step, "on_error"), "steps")));
                }
                case "iterator" -> {
                    requiredText(step, "name");
                    JsonNode items = step.path("items");
                    if (!(items.isTextual() && items.asText().startsWith("ctx.") && items.asText().length() > 4)
                            && !items.isArray()) {
                        throw new IllegalArgumentException("iterator.items must be a ctx path or a list");
                    }
                    if (!step.has("collect")) throw new IllegalArgumentException("iterator.collect is required");
                    ArrayNode body = array(step.path("steps"), "iterator.steps");
                    if (body.isEmpty()) throw new IllegalArgumentException("iterator.steps must contain at least one step");
                    activities.addAll(usedActivities(body));
                }
                case "goto" -> requiredText(step, "target");
                case "wait" -> {
                    for (JsonNode signal : optionalArray(step, "signals")) {
                        if (!signal.isTextual() || signal.textValue().isBlank()) {
                            throw new IllegalArgumentException("wait signals must be non-empty strings");
                        }
                    }
                    if (step.has("timeout")) {
                        DslExpressions.duration(requiredText(step, "timeout"));
                    }
                }
                default -> throw new IllegalArgumentException("Unsupported step type " + type(step));
            }
        }
        return activities;
    }

    public static void checkControlFlow(ArrayNode steps) {
        Set<String> names = new LinkedHashSet<>();
        for (JsonNode step : steps) {
            String name = text(step, "name", null);
            if (name != null && !names.add(name)) throw new IllegalArgumentException("Duplicate step: " + name);
        }
        checkSteps(steps, names, true, false);
    }

    private static void checkSteps(ArrayNode steps, Set<String> names, boolean top, boolean insideIterator) {
        for (JsonNode step : steps) {
            String type = type(step);
            if (type.equals("wait") && (!top || (optionalArray(step, "signals").isEmpty() && !step.hasNonNull("timeout")))) {
                throw new IllegalArgumentException("wait requires a top-level step with a signal or timeout");
            }
            if (type.equals("parallel") && optionalArray(step, "activities").isEmpty()) {
                throw new IllegalArgumentException("parallel requires at least one Activity");
            }
            if (type.equals("goto")) checkTarget(requiredText(step, "target"), names, insideIterator);
            if (type.equals("iterator")) checkSteps(array(step.path("steps"), "iterator.steps"), names, false, true);
            for (JsonNode branch : optionalArray(step, "branches")) checkBranch(branch, names, insideIterator);
            for (String key : Set.of("default", "on_error")) {
                if (step.has(key)) checkBranch(optionalObject(step, key), names, insideIterator);
            }
        }
    }

    private static void checkBranch(JsonNode branch, Set<String> names, boolean insideIterator) {
        String target = text(branch, "goto", null);
        if (target == null) target = text(branch, "return_to", null);
        if (target != null) checkTarget(target, names, insideIterator);
        checkSteps(optionalArray(branch, "steps"), names, false, insideIterator);
    }

    private static void checkTarget(String target, Set<String> names, boolean insideIterator) {
        if (insideIterator) throw new IllegalArgumentException("goto cannot leave an iterator body");
        if (!names.contains(target)) throw new IllegalArgumentException("Unknown goto target " + target);
    }

    private static String activityName(JsonNode step) {
        optionalObject(step, "config");
        return requiredText(step, "activity");
    }

    private static void validateOutput(JsonNode step) {
        if (!step.has("output")) {
            return;
        }
        JsonNode output = step.path("output");
        if (output.isTextual()) {
            return;
        }
        if (output.isArray() || output.isObject()) {
            for (JsonNode value : output) {
                if (!value.isTextual() || value.asText().isBlank()) {
                    throw new IllegalArgumentException("output array and mapping values must be non-empty paths");
                }
            }
            return;
        }
        throw new IllegalArgumentException("output must be a string, array or mapping");
    }

    private static void resolveNamedConditions(ArrayNode steps, ObjectNode conditions) {
        for (JsonNode step : steps) {
            if (type(step).equals("conditional")) {
                if (step.path("condition").asText().equals("on_named")) {
                    ArrayNode expressions = optionalArray(step, "expressions");
                    for (int index = 0; index < expressions.size(); index++) {
                        String name = expressions.get(index).asText();
                        if (conditions.has(name)) {
                            expressions.set(index, JSON.textNode(requiredText(conditions.get(name), "expression")));
                        }
                    }
                }
                for (JsonNode branch : optionalArray(step, "branches")) {
                    resolveNamedConditions(optionalArray(branch, "steps"), conditions);
                }
                resolveNamedConditions(optionalArray(optionalObject(step, "default"), "steps"), conditions);
            } else if (type(step).equals("iterator")) {
                resolveNamedConditions(array(step.path("steps"), "iterator.steps"), conditions);
            } else if (type(step).equals("subflow")) {
                resolveNamedConditions(optionalArray(optionalObject(step, "on_error"), "steps"), conditions);
            }
        }
    }

    private static void checkSubflows(ArrayNode steps, ObjectNode subflows) {
        for (JsonNode step : steps) {
            if (type(step).equals("subflow")) {
                String name = requiredText(step, "workflow");
                if (!subflows.has(name)) {
                    throw new IllegalArgumentException("Subflow is not defined: " + name);
                }
                checkSubflows(optionalArray(optionalObject(step, "on_error"), "steps"), subflows);
            } else if (type(step).equals("iterator")) {
                checkSubflows(array(step.path("steps"), "iterator.steps"), subflows);
            } else if (type(step).equals("conditional")) {
                for (JsonNode branch : optionalArray(step, "branches")) {
                    checkSubflows(optionalArray(branch, "steps"), subflows);
                }
                checkSubflows(optionalArray(optionalObject(step, "default"), "steps"), subflows);
            }
        }
    }
}
