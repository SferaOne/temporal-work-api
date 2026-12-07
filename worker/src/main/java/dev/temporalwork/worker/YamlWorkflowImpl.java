package dev.temporalwork.worker;

import dev.temporalwork.shared.DslExpressions;
import dev.temporalwork.shared.ScenarioCompiler;
import dev.temporalwork.shared.WorkflowInput;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.PermanentActivityException;
import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.ChildWorkflowFailure;
import io.temporal.workflow.ActivityStub;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.ChildWorkflowStub;
import io.temporal.workflow.DynamicSignalHandler;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.unsafe.WorkflowUnsafe;
import dev.temporalwork.shared.Telemetry;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static dev.temporalwork.plugin.JsonValues.*;

public final class YamlWorkflowImpl implements YamlWorkflow {
    private static final org.slf4j.Logger LOG = Workflow.getLogger(YamlWorkflowImpl.class);
    private static final org.slf4j.Logger EVENTS = org.slf4j.LoggerFactory.getLogger(YamlWorkflowImpl.class);
    private static final String TIMED_OUT = "__timeout__";
    private static final int MAX_GOTO = 1_000;

    private final WorkflowInput localScenario;
    private final List<String> completedSteps = new ArrayList<>();
    private final Map<String, Waiter> waitersByStep = new LinkedHashMap<>();
    private final List<Waiter> waiters = new ArrayList<>();
    private final List<Signal> bufferedSignals = new ArrayList<>();
    private ObjectNode context = JSON.objectNode();
    private ObjectNode subflows = JSON.objectNode();
    private ObjectNode snapshot = JSON.objectNode();
    private String currentStep;
    private String explicitGoto;
    private int iterationDepth;
    private int iteratedChildren;

    public YamlWorkflowImpl() {
        this(null);
    }

    YamlWorkflowImpl(WorkflowInput localScenario) {
        this.localScenario = localScenario;
    }

    @Override
    public ObjectNode run(WorkflowInput input) {
        try {
            event("started", null, null);
            if (input.localScenario()) {
                if (localScenario == null) throw new IllegalArgumentException("This queue has no installed scenario package");
                input = new WorkflowInput(input.contextParams(), localScenario.steps(), localScenario.activityConfigs(),
                        localScenario.waiter(), localScenario.subflows());
            }
            var result = interpret(input);
            event("completed", currentStep, null);
            return result;
        } catch (IllegalArgumentException failure) {
            event("failed", currentStep, null);
            throw ApplicationFailure.newNonRetryableFailureWithCause(
                    failure.getMessage(), "InvalidWorkflowDsl", failure);
        } catch (RuntimeException failure) {
            event("failed", currentStep, null);
            throw failure;
        }
    }

    private ObjectNode interpret(WorkflowInput input) {
        context = input.contextParams().deepCopy();
        subflows = input.subflows();
        for (String key : List.of("data", "results", "wait_results")) {
            if (context.has(key)) {
                object(context.get(key), "context." + key);
            } else {
                context.putObject(key);
            }
        }
        if (!context.has("error")) {
            context.putNull("error");
        }
        context.put("workflow_id", Workflow.getInfo().getWorkflowId());
        context.put("run_id", Workflow.getInfo().getRunId());
        context.put("start_time", Instant.ofEpochMilli(Workflow.getInfo().getRunStartedTimestampMillis())
                .atOffset(ZoneOffset.UTC).toString().replace('T', ' ').replace("Z", "+00:00"));

        Map<String, Integer> positions = new LinkedHashMap<>();
        for (int index = 0; index < input.steps().size(); index++) {
            JsonNode step = input.steps().get(index);
            if (step.path("name").isTextual() && !step.path("name").asText().isBlank()) {
                positions.put(step.path("name").asText(), index);
            }
            if (ScenarioCompiler.type(step).equals("wait")) {
                List<String> signals = new ArrayList<>();
                optionalArray(step, "signals").forEach(signal -> signals.add(signal.asText()));
                Duration timeout = step.has("timeout") ? DslExpressions.duration(requiredText(step, "timeout")) : null;
                Waiter waiter = new Waiter(List.copyOf(signals), timeout);
                waiters.add(waiter);
                waitersByStep.put(text(step, "name", "wait"), waiter);
            }
        }
        Workflow.registerListener((DynamicSignalHandler) (name, args) -> acceptSignal(
                new Signal(name, args.getSize() == 0 ? JSON.nullNode() : args.get(0, JsonNode.class))));

        int index = 0;
        int jumps = 0;
        while (index < input.steps().size()) {
            JsonNode step = input.steps().get(index);
            currentStep = text(step, "name", "unknown");
            execute(step, input.activityConfigs());
            completedSteps.add(currentStep);
            snapshot = snapshot();

            JsonNode legacyTarget = context.remove("__goto__");
            boolean directJump = explicitGoto != null;
            String target = explicitGoto;
            explicitGoto = null;
            if (target == null && legacyTarget != null) target = legacyTarget.asText();
            Integer next = target == null ? null : positions.get(target);
            if (directJump && next == null) throw new IllegalArgumentException("Unknown goto target " + target);
            if (next == null) {
                index++;
            } else if (++jumps > MAX_GOTO) {
                context.put("error", "Превышен лимит переходов (" + MAX_GOTO + ")");
                index++;
            } else {
                context.remove("error");
                index = next;
            }
        }

        currentStep = "completed";
        ObjectNode result = JSON.objectNode();
        result.put("success", context.path("error").isNull() || context.path("error").isMissingNode());
        for (String key : List.of("data", "results", "wait_results")) {
            result.set(key, context.path(key));
        }
        ObjectNode resultContext = context.deepCopy();
        resultContext.remove(List.of("data", "error", "results", "wait_results"));
        result.set("context", resultContext);
        return (ObjectNode) clean(result);
    }

    private void event(String phase, String step, String childId) {
        if (WorkflowUnsafe.isReplaying()) return;
        var info = Workflow.getInfo();
        String root = info.getRootWorkflowId().orElse(info.getWorkflowId());
        String parent = info.getParentWorkflowId().orElse("");
        var span = Telemetry.workflowEvent(phase)
                .setAttribute("temporal.workflow.id", info.getWorkflowId())
                .setAttribute("temporal.run.id", info.getRunId())
                .setAttribute("temporal.root.workflow.id", root)
                .setAttribute("temporal.parent.workflow.id", parent)
                .setAttribute("temporal.task_queue", info.getTaskQueue());
        if (step != null) span.setAttribute("scenario.step", step);
        if (childId != null) span.setAttribute("temporal.child.workflow.id", childId);
        boolean failed = phase.endsWith("failed");
        if (failed) span.setStatus(io.opentelemetry.api.trace.StatusCode.ERROR);
        try (var ignored = span.makeCurrent()) {
            var entry = (failed ? EVENTS.atError() : EVENTS.atInfo())
                    .addKeyValue("phase", phase).addKeyValue("workflow_id", info.getWorkflowId())
                    .addKeyValue("run_id", info.getRunId()).addKeyValue("root_workflow_id", root)
                    .addKeyValue("task_queue", info.getTaskQueue());
            if (!parent.isEmpty()) entry.addKeyValue("parent_workflow_id", parent);
            if (step != null) entry.addKeyValue("step", step);
            if (childId != null) entry.addKeyValue("child_workflow_id", childId);
            entry.log("Workflow {}", phase);
        } finally { span.end(); }
    }

    private void execute(JsonNode step, ObjectNode configs) {
        LOG.debug("step={} type={} workflow_id={} run_id={}", step.path("name").asText(),
                ScenarioCompiler.type(step), Workflow.getInfo().getWorkflowId(), Workflow.getInfo().getRunId());
        switch (ScenarioCompiler.type(step)) {
            case "sequential" -> executeActivity(step, configs);
            case "parallel" -> executeParallel(optionalArray(step, "activities"), configs);
            case "conditional" -> executeConditional(step, configs);
            case "wait" -> executeWait(step);
            case "subflow" -> executeChild(step, configs);
            case "iterator" -> executeIterator(step, configs);
            case "goto" -> requestJump(step);
            default -> throw new IllegalArgumentException("Unsupported step type " + ScenarioCompiler.type(step));
        }
    }

    private void executeSteps(ArrayNode steps, ObjectNode configs) {
        for (JsonNode step : steps) {
            execute(step, configs);
            if (explicitGoto != null) return;
        }
    }

    private void requestJump(JsonNode step) {
        if (iterationDepth > 0) throw new IllegalArgumentException("goto cannot leave an iterator body");
        explicitGoto = requiredText(step, "target");
    }

    private void executeIterator(JsonNode step, ObjectNode configs) {
        String name = requiredText(step, "name");
        ArrayNode items = array(iteratorValue(step.path("items")), "iterator.items");
        ArrayNode steps = array(step.path("steps"), "iterator.steps");
        JsonNode collect = step.path("collect");
        if (collect.isMissingNode()) throw new IllegalArgumentException("iterator.collect is required");
        ObjectNode parent = context;
        ArrayNode results = JSON.arrayNode();
        iterationDepth++;
        try {
            for (int index = 0; index < items.size(); index++) {
                context = parent.deepCopy();
                context.set("item", items.get(index));
                context.put("index", index);
                context.putNull("error");
                executeSteps(steps, configs);
                if (!context.path("error").isNull()) {
                    throw ApplicationFailure.newNonRetryableFailure(
                            name + "[" + index + "]: " + context.path("error").asText(), "IteratorBodyFailed");
                }
                results.add(iteratorValue(collect));
            }
        } finally {
            context = parent;
            iterationDepth--;
        }
        storeResult(step, name, results);
    }

    private JsonNode iteratorValue(JsonNode value) {
        try {
            return resolve(value, context);
        } catch (PermanentActivityException failure) {
            throw new IllegalArgumentException(failure.getMessage(), failure);
        }
    }

    private void executeActivity(JsonNode step, ObjectNode configs) {
        String name = requiredText(step, "activity");
        JsonNode definition = configs.path(name);
        JsonNode result = activity(definition).execute(name, JsonNode.class, activityArguments(step, definition));
        storeResult(step, name, result);
    }

    private void executeParallel(ArrayNode steps, ObjectNode configs) {
        List<Promise<RuntimeException>> outcomes = new ArrayList<>();
        for (JsonNode step : steps) {
            String name = requiredText(step, "activity");
            JsonNode definition = configs.path(name);
            Promise<JsonNode> call = activity(definition)
                    .executeAsync(name, JsonNode.class, activityArguments(step, definition));
            outcomes.add(call.handle((result, failure) -> {
                if (failure == null) {
                    storeResult(step, name, result);
                }
                return failure;
            }));
        }
        Promise.allOf(outcomes).get();
        for (Promise<RuntimeException> outcome : outcomes) {
            RuntimeException failure = outcome.get();
            if (failure != null) {
                context.put("error", failure.getMessage());
            }
        }
    }

    private Object[] activityArguments(JsonNode step, JsonNode definition) {
        ObjectNode input = context.deepCopy();
        if (!definition.has("config") && !step.has("config")) {
            return new Object[]{input};
        }
        ObjectNode config = optionalObject(definition, "config").deepCopy();
        config.setAll(optionalObject(step, "config"));
        return new Object[]{input, config};
    }

    private static ActivityStub activity(JsonNode config) {
        ActivityOptions.Builder options = ActivityOptions.newBuilder()
                .setStartToCloseTimeout(Duration.ofSeconds(integer(config, "timeout", 30, 1)))
                .setRetryOptions(RetryOptions.newBuilder()
                        .setMaximumAttempts(integer(config, "retries", 3, 0)).build());
        if (config.has("task_queue")) {
            options.setTaskQueue(requiredText(config, "task_queue"));
        }
        return Workflow.newUntypedActivityStub(options.build());
    }

    private void storeResult(JsonNode step, String name, JsonNode result) {
        copyOutput(step, result);
        ((ObjectNode) context.path("results")).set(name, result);
    }

    private void copyOutput(JsonNode step, JsonNode result) {
        JsonNode outputs = step.path("output");
        if (outputs.isObject()) {
            outputs.properties().forEach(field -> copyField(result, field.getKey(), field.getValue().asText()));
        } else if (outputs.isArray()) {
            outputs.forEach(field -> copyField(result, field.asText(), field.asText()));
        } else if (outputs.isTextual()) {
            for (String field : outputs.asText().split("[,;|]")) {
                String key = field.strip();
                if (!key.isEmpty()) {
                    copyField(result, key, key);
                }
            }
        }
    }

    private void copyField(JsonNode result, String key, String path) {
        JsonNode value = result == null ? JSON.nullNode() : result.isObject() ? atPath(result, path) : result;
        object(context.path("data"), "context.data").set(key, value.isMissingNode() ? JSON.nullNode() : value);
    }

    private void executeConditional(JsonNode step, ObjectNode configs) {
        String condition = step.path("condition").asText("");
        ArrayNode branches = optionalArray(step, "branches");
        if (condition.equals("on_failure") && branches.isEmpty() && step.path("activity").isTextual()) {
            if (DslExpressions.truth(context.path("error"))) {
                executeActivity(step, configs);
            }
            return;
        }
        String value = matchValue(step, condition);
        if (value == null) {
            return;
        }
        JsonNode fallback = step.path("default");
        for (JsonNode branch : branches) {
            if (matches(branch.path("case"), value, condition)) {
                executeBranch(branch, configs);
                return;
            }
            if (fallback.isMissingNode() && branch.path("case").asText().equals("__default__")) {
                fallback = branch;
            }
        }
        executeBranch(fallback, configs);
    }

    private void executeBranch(JsonNode branch, ObjectNode configs) {
        executeSteps(optionalArray(branch, "steps"), configs);
        if (explicitGoto != null) return;
        String target = branch.path("goto").asText("");
        if (target.isEmpty()) {
            target = branch.path("return_to").asText("");
        }
        if (!target.isEmpty()) {
            if (iterationDepth > 0) throw new IllegalArgumentException("goto cannot leave an iterator body");
            context.put("__goto__", target);
        }
    }

    private String matchValue(JsonNode step, String condition) {
        String source = step.path("source").asText("");
        switch (condition) {
            case "on_failure":
                if (DslExpressions.truth(context.path("error"))
                        && (source.isEmpty() || source.equals("*") || source.equals("ActivityError"))) {
                    return "ActivityError";
                }
                return null;
            case "on_wait_result":
                String waitName = source.isEmpty() ? step.path("wait_name").asText("") : source;
                JsonNode result = context.path("wait_results").path(waitName);
                if (!result.isObject()) {
                    return null;
                }
                String signal = result.path("source").asText(TIMED_OUT);
                context.put("last_signal_name", signal);
                context.set("last_signal_data", result.path("payload"));
                return signal;
            case "on_named":
                ArrayNode expressions = optionalArray(step, "expressions");
                if (expressions.isEmpty()) {
                    return null;
                }
                StringBuilder bits = new StringBuilder();
                for (JsonNode expression : expressions) {
                    bits.append(DslExpressions.truth(DslExpressions.evaluate(expression.asText(), context)) ? '1' : '0');
                }
                context.put("__" + text(step, "name", "named") + "_bits", bits.toString());
                return bits.toString();
            case "on_choice", "on_boolean", "on_bits":
                if (source.isEmpty()) {
                    return null;
                }
                JsonNode value = DslExpressions.evaluate(source, context);
                if (condition.equals("on_boolean")) {
                    return Boolean.toString(DslExpressions.truth(value));
                }
                if (condition.equals("on_bits")) {
                    if (value.isIntegralNumber()) {
                        return value.bigIntegerValue().toString(2);
                    }
                    if (value.isBoolean()) {
                        return value.booleanValue() ? "1" : "0";
                    }
                }
                return DslExpressions.display(value);
            default:
                return null;
        }
    }

    private static boolean matches(JsonNode expected, String value, String condition) {
        if (expected.isArray()) {
            for (JsonNode item : expected) {
                if (matches(item, value, condition)) {
                    return true;
                }
            }
            return false;
        }
        String branch;
        if (expected.isBoolean() && (condition.equals("on_named") || condition.equals("on_boolean"))) {
            branch = expected.asText();
        } else if (expected.isTextual() && !expected.textValue().equals("__default__")) {
            branch = expected.textValue();
        } else {
            return false;
        }
        if (condition.equals("on_named") && (branch.equals("true") || branch.equals("false"))) {
            return branch.equals("true") == value.chars().allMatch(bit -> bit == '1');
        }
        return branch.equals(value);
    }

    private void executeChild(JsonNode step, ObjectNode configs) {
        String name = requiredText(step, "workflow");
        ObjectNode definition = object(subflows.path(name), "subflows." + name);
        ObjectNode childContext = JSON.objectNode();
        optionalObject(step, "input").properties().forEach(entry -> {
            JsonNode value = entry.getValue();
            childContext.set(entry.getKey(), value.isTextual()
                    ? DslExpressions.evaluate(value.asText(), context) : value.deepCopy());
        });
        WorkflowInput childInput = new WorkflowInput(childContext, optionalArray(definition, "steps"),
                optionalObject(definition, "activity_configs"), definition.path("is_waiter").asBoolean(),
                optionalObject(definition, "subflows"), definition.path("local_scenario").asBoolean());

        String childId = Workflow.getInfo().getWorkflowId() + "_subflow_" + text(step, "name", "anon");
        if (iterationDepth > 0) childId += "_iter_" + ++iteratedChildren;
        ChildWorkflowOptions.Builder options = ChildWorkflowOptions.newBuilder()
                .setWorkflowId(childId)
                .setTaskQueue(requiredText(definition, "task_queue"));
        if (step.has("timeout")) {
            options.setWorkflowExecutionTimeout(DslExpressions.duration(requiredText(step, "timeout")));
        }
        ChildWorkflowStub child = Workflow.newUntypedChildWorkflowStub(TYPE, options.build());
        try {
            event("child_requested", text(step, "name", "anon"), childId);
            JsonNode result = child.execute(JsonNode.class, childInput);
            event("child_completed", text(step, "name", "anon"), childId);
            storeResult(step, name, result);
        } catch (ChildWorkflowFailure failure) {
            event("child_failed", text(step, "name", "anon"), childId);
            if (CancellationScope.current().isCancelRequested()) {
                throw failure;
            }
            context.put("error", failure.getMessage());
            executeSteps(optionalArray(optionalObject(step, "on_error"), "steps"), configs);
        }
    }

    private void acceptSignal(Signal signal) {
        for (Waiter waiter : waiters) {
            if (waiter.accept(signal)) {
                return;
            }
        }
        bufferedSignals.add(signal);
    }

    private void executeWait(JsonNode step) {
        String name = text(step, "name", "wait");
        Waiter waiter = waitersByStep.get(name);
        if (waiter == null) {
            context.put("error", "No waiter found for step '" + name + "'");
            return;
        }
        if (waiter.completed) {
            waiter.reset();
        }
        Iterator<Signal> pending = bufferedSignals.iterator();
        while (pending.hasNext()) {
            if (waiter.accept(pending.next())) {
                pending.remove();
            }
        }

        Signal signal = waiter.await();
        ObjectNode result = JSON.objectNode().put("source", signal.name()).put("waiter_name", name);
        result.set("payload", signal.payload());
        object(context.path("wait_results"), "wait_results").set(name, result);
        copyOutput(step, result);
    }

    private ObjectNode snapshot() {
        ObjectNode value = JSON.objectNode();
        for (String key : List.of("data", "results", "wait_results", "error", "workflow_id", "run_id")) {
            value.set(key, context.has(key) ? context.get(key).deepCopy() : JSON.nullNode());
        }
        return value;
    }

    @Override
    public ObjectNode getProgress() {
        ObjectNode result = JSON.objectNode().put("workflow_id", Workflow.getInfo().getWorkflowId())
                .put("status", "completed".equals(currentStep) ? "completed" : "running")
                .put("current_step", currentStep);
        ArrayNode completed = result.putArray("completed_steps");
        completedSteps.forEach(completed::add);
        result.set("intermediate_result", snapshot.deepCopy());
        boolean unfinishedWait = waiters.stream().anyMatch(waiter -> !waiter.completed);
        result.put("is_waiting", currentStep != null && !"completed".equals(currentStep) && unfinishedWait);
        ArrayNode active = result.putArray("active_waiter_signals");
        for (Waiter waiter : waiters) {
            if (!waiter.completed) {
                ArrayNode signals = active.addArray();
                waiter.names.forEach(signals::add);
            }
        }
        result.put("buffered_signals_count", bufferedSignals.size());
        return result;
    }

    private static JsonNode clean(JsonNode value) {
        if (value.isObject()) {
            ObjectNode result = JSON.objectNode();
            value.properties().forEach(entry -> {
                if (!entry.getKey().startsWith("_")) {
                    result.set(entry.getKey(), clean(entry.getValue()));
                }
            });
            return result;
        }
        if (value.isArray()) {
            ArrayNode result = JSON.arrayNode();
            value.forEach(item -> result.add(clean(item)));
            return result;
        }
        return value;
    }

    private record Signal(String name, JsonNode payload) {}

    private static final class Waiter {
        private final List<String> names;
        private final Duration timeout;
        private final Map<String, Signal> received = new LinkedHashMap<>();
        private Duration remaining;
        private boolean completed;

        private Waiter(List<String> names, Duration timeout) {
            this.names = names;
            this.timeout = timeout;
        }

        private boolean accept(Signal signal) {
            if (completed || !names.contains(signal.name()) || received.containsKey(signal.name())) {
                return false;
            }
            received.put(signal.name(), signal);
            return true;
        }

        private void reset() {
            received.clear();
            completed = false;
        }

        private Signal await() {
            Duration budget = remaining == null ? timeout : remaining;
            if (budget == null && names.isEmpty()) {
                throw new IllegalArgumentException("wait requires at least a signal or timeout");
            }
            long start = Workflow.currentTimeMillis();
            boolean reached;
            if (budget == null) {
                Workflow.await(() -> !received.isEmpty());
                reached = true;
            } else {
                reached = !budget.isZero() && Workflow.await(budget, () -> !received.isEmpty());
            }
            Duration elapsed = Duration.ofMillis(Workflow.currentTimeMillis() - start);
            completed = true;
            if (!reached || (budget != null && elapsed.compareTo(budget) >= 0)) {
                remaining = null;
                return new Signal(TIMED_OUT, JSON.nullNode());
            }
            if (budget != null) {
                remaining = budget.minus(elapsed);
            }
            return names.stream().filter(received::containsKey).map(received::get).findFirst().orElseThrow();
        }
    }
}
