package dev.temporalwork.worker;

import dev.temporalwork.shared.Documents;
import dev.temporalwork.shared.WorkflowInput;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.temporal.activity.Activity;
import io.temporal.activity.DynamicActivity;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowNotFoundException;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.failure.ApplicationFailure;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static dev.temporalwork.plugin.JsonValues.JSON;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(35)
class YamlWorkflowTest {
    @Test
    void parentWaitsForChildAndSignalGoesToChildInstance() throws Exception {
        try (TestWorkflowEnvironment temporal = TestWorkflowEnvironment.newInstance()) {
            temporal.newWorker("parent").registerWorkflowImplementationTypes(YamlWorkflowImpl.class);
            temporal.newWorker("payment").registerWorkflowImplementationTypes(YamlWorkflowImpl.class);
            temporal.start();
            WorkflowInput parentInput = input("""
                    {
                      "steps": [
                        {"name":"pay","type":"subflow","workflow":"Payment","input":{"policy_id":"ctx.policy_id"}}
                      ],
                      "context_params":{"policy_id":"p42"},
                      "subflows":{
                        "Payment":{
                          "task_queue":"payment","is_waiter":true,"steps":[
                            {"name":"await_payment","type":"wait","signals":["paid"],"timeout":"360h"},
                            {"name":"route","type":"conditional","condition":"on_wait_result","source":"await_payment",
                             "branches":[{"case":"paid","steps":[]}]}
                          ]
                        }
                      }
                    }
                    """);
            YamlWorkflow parent = workflow(temporal, "parent", "parent-1");
            WorkflowClient.start(parent::run, parentInput);
            WorkflowStub child = temporal.getWorkflowClient().newUntypedWorkflowStub("parent-1_subflow_pay");
            ObjectNode childProgress = progressWhenReady(child);
            assertEquals("await_payment", childProgress.path("current_step").asText());
            assertTrue(childProgress.path("is_waiting").asBoolean());
            assertEquals("pay", parent.getProgress().path("current_step").asText());

            WorkflowStub.fromTyped(parent).signal("paid", JSON.objectNode().put("amount", 1));
            child.signal("paid", JSON.objectNode().put("amount", 25));
            ObjectNode result = WorkflowStub.fromTyped(parent).getResult(ObjectNode.class);
            assertTrue(result.path("success").asBoolean());
            assertEquals(25, result.at("/results/Payment/wait_results/await_payment/payload/amount").asInt());
            assertEquals("p42", result.at("/results/Payment/context/policy_id").asText());
            assertEquals("paid", result.at("/results/Payment/context/last_signal_name").asText());
        }
    }

    @Test
    void keepsFirstSignalWhenDuplicateArrivesBeforeTheWaitStep() throws Exception {
        try (TestWorkflowEnvironment temporal = TestWorkflowEnvironment.newInstance()) {
            var preparing = new CountDownLatch(1);
            var proceed = new CountDownLatch(1);
            Worker worker = temporal.newWorker("early-signal");
            worker.registerWorkflowImplementationTypes(YamlWorkflowImpl.class);
            worker.registerActivitiesImplementations((DynamicActivity) values -> {
                preparing.countDown();
                try {
                    if (!proceed.await(15, TimeUnit.SECONDS)) throw new IllegalStateException("Test did not release Activity");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
                return JSON.objectNode();
            });
            temporal.start();
            YamlWorkflow payment = workflow(temporal, "early-signal", "early-payment");
            WorkflowClient.start(payment::run, input("""
                    {"steps":[
                      {"name":"prepare","activity":"Prepare"},
                      {"name":"await_payment","type":"wait","signals":["paid"],"timeout":"1h"}
                    ]}
                    """));
            var execution = WorkflowStub.fromTyped(payment);
            try {
                assertTrue(preparing.await(8, TimeUnit.SECONDS));
                execution.signal("paid", JSON.objectNode().put("amount", 25));
                execution.signal("paid", JSON.objectNode().put("amount", 999));
            } finally {
                proceed.countDown();
            }
            var result = execution.getResult(10, TimeUnit.SECONDS, ObjectNode.class);
            assertEquals(25, result.at("/wait_results/await_payment/payload/amount").asInt());
        }
    }

    @Test
    void emitsTimeoutResultAndRunsTimeoutBranch() throws Exception {
        try (TestWorkflowEnvironment temporal = TestWorkflowEnvironment.newInstance()) {
            Worker worker = temporal.newWorker("timers");
            worker.registerWorkflowImplementationTypes(YamlWorkflowImpl.class);
            worker.registerActivitiesImplementations((DynamicActivity) values ->
                    JSON.objectNode().put("status", "expired"));
            temporal.start();
            ObjectNode result = workflow(temporal, "timers", "deadline").run(input("""
                    {
                      "steps": [
                        {"name":"await_payment","type":"wait","signals":["paid"],"timeout":"2h"},
                        {"name":"route","type":"conditional","condition":"on_wait_result","source":"await_payment",
                         "branches":[{"case":"__timeout__","steps":[{"activity":"SetStatus","output":"status"}]}]}
                      ]
                    }
                    """));
            assertTrue(result.path("success").asBoolean());
            assertEquals("__timeout__", result.at("/wait_results/await_payment/source").asText());
            assertEquals("expired", result.at("/data/status").asText());
        }
    }

    @Test
    void parallelWaitsForEachActivityAndKeepsSuccessfulOutput() throws Exception {
        try (TestWorkflowEnvironment temporal = TestWorkflowEnvironment.newInstance()) {
            Worker worker = temporal.newWorker("parallel");
            worker.registerWorkflowImplementationTypes(YamlWorkflowImpl.class);
            worker.registerActivitiesImplementations((DynamicActivity) values -> {
                String type = Activity.getExecutionContext().getInfo().getActivityType();
                return switch (type) {
                    case "Good" -> JSON.objectNode().put("ok", 42);
                    case "Fail" -> throw ApplicationFailure.newNonRetryableFailure("failed", "TestFailure");
                    case "Recover" -> JSON.objectNode().put("recovered", true);
                    default -> throw new IllegalStateException(type);
                };
            });
            temporal.start();
            ObjectNode result = workflow(temporal, "parallel", "two-calls").run(input("""
                    {
                      "steps": [
                        {"type":"parallel","activities":[{"activity":"Fail"},{"activity":"Good","output":"ok"}]},
                        {"type":"conditional","condition":"on_failure","activity":"Recover","output":"recovered"}
                      ]
                    }
                    """));
            assertFalse(result.path("success").asBoolean());
            assertEquals(42, result.at("/data/ok").asInt());
            assertTrue(result.at("/data/recovered").asBoolean());
        }
    }

    @Test
    void gotoRepeatsNamedTopLevelStep() throws Exception {
        try (TestWorkflowEnvironment temporal = TestWorkflowEnvironment.newInstance()) {
            Worker worker = temporal.newWorker("loops");
            worker.registerWorkflowImplementationTypes(YamlWorkflowImpl.class);
            worker.registerActivitiesImplementations((DynamicActivity) values -> {
                ObjectNode context = values.get(0, ObjectNode.class);
                return JSON.objectNode().put("counter", context.at("/data/counter").asInt(0) + 1);
            });
            temporal.start();
            ObjectNode result = workflow(temporal, "loops", "go-back").run(input("""
                    {
                      "steps": [
                        {"name":"count","activity":"Increment","output":"counter"},
                        {"name":"loop","type":"conditional","condition":"on_boolean","source":"ctx.data.counter < 3",
                         "branches":[{"case":"true","steps":[],"goto":"count"}]}
                      ]
                    }
                    """));
            assertTrue(result.path("success").asBoolean());
            assertEquals(3, result.at("/data/counter").asInt());
        }
    }

    @Test
    void iteratorCollectsOrderedValuesAndGotoSkipsRemainingSteps() throws Exception {
        try (TestWorkflowEnvironment temporal = TestWorkflowEnvironment.newInstance()) {
            Worker worker = temporal.newWorker("iterate");
            worker.registerWorkflowImplementationTypes(YamlWorkflowImpl.class);
            worker.registerActivitiesImplementations((DynamicActivity) values -> {
                ObjectNode context = values.get(0, ObjectNode.class);
                if (context.path("item").isMissingNode()) throw new AssertionError("The goto should skip this Activity");
                return JSON.objectNode().put("value", context.path("item").asText().toUpperCase(java.util.Locale.ROOT));
            });
            temporal.start();
            WorkflowInput definition = input("""
                    {
                      "context_params": {"item":"outside","data":{"ids":["a","b","a"]}},
                      "steps": [
                        {"name":"process","type":"iterator","items":"ctx.data.ids","output":"values",
                         "steps":[{"activity":"Read","output":"value"}],
                         "collect":{"position":"ctx.index","value":"ctx.data.value"}},
                        {"name":"leave","type":"goto","target":"empty"},
                        {"name":"skipped","activity":"Read"},
                        {"name":"empty","type":"iterator","items":[],"output":"empty",
                         "collect":"ctx.item","steps":[{"activity":"Read"}]}
                      ]
                    }
                    """);
            ObjectNode result = workflow(temporal, "iterate", "iterator-and-goto").run(definition);
            assertTrue(result.path("success").asBoolean());
            assertEquals("[{\"position\":0,\"value\":\"A\"},{\"position\":1,\"value\":\"B\"},{\"position\":2,\"value\":\"A\"}]",
                    result.at("/data/values").toString());
            assertEquals("[]", result.at("/data/empty").toString());
            assertTrue(result.at("/data/value").isMissingNode());
            assertEquals("outside", result.at("/context/item").asText());
        }
    }

    private static WorkflowInput input(String json) throws Exception {
        return Documents.JSON.readValue(json, WorkflowInput.class);
    }

    private static YamlWorkflow workflow(TestWorkflowEnvironment temporal, String queue, String id) {
        return temporal.getWorkflowClient().newWorkflowStub(YamlWorkflow.class,
                WorkflowOptions.newBuilder().setTaskQueue(queue).setWorkflowId(id).build());
    }

    private static ObjectNode progressWhenReady(WorkflowStub stub) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                ObjectNode progress = stub.query("get_progress", ObjectNode.class);
                if (progress.path("is_waiting").asBoolean()) {
                    return progress;
                }
            } catch (WorkflowNotFoundException ignored) {
                // The child can still be waiting for its first workflow task.
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Child never began waiting");
    }
}
