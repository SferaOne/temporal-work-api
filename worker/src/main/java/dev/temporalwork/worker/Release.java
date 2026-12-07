package dev.temporalwork.worker;

import dev.temporalwork.shared.Documents;
import dev.temporalwork.shared.ScenarioCompiler;
import dev.temporalwork.shared.WorkflowInput;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;

import static dev.temporalwork.plugin.JsonValues.*;

record Release(Path directory, String target, String namespace, String queue, Path scenario,
               ArrayNode plugins, ObjectNode bindings, ObjectNode catalog, ObjectNode connections,
               ObjectNode schemas, ObjectNode queueOverrides, ObjectNode activityQueues, String startContextSchema, ObjectNode packageChildQueues,
               ObjectNode configurationSchemas) {
    static Release read(Path file) throws IOException {
        Path resolved;
        try {
            resolved = file.toAbsolutePath().toRealPath();
        } catch (NoSuchFileException failure) {
            throw new IOException("Release file not found: " + file.toAbsolutePath(), failure);
        }
        return fromDocument(resolved.getParent(), Documents.readYaml(resolved));
    }

    static Release fromDocument(Path directory, ObjectNode root) throws IOException {
        Path scenario = root.has("scenario")
                ? Documents.releaseFile(directory, requiredText(root, "scenario")) : null;
        String target = text(root, "target", "127.0.0.1:7233");
        String namespace = text(root, "namespace", "default");
        return new Release(directory,
                System.getenv().getOrDefault("TEMPORAL_ADDRESS", target),
                System.getenv().getOrDefault("TEMPORAL_NAMESPACE", namespace),
                requiredText(root, "task-queue"), scenario, optionalArray(root, "plugins"),
                optionalObject(root, "bindings"), optionalObject(root, "catalog"),
                optionalObject(root, "connections"), optionalObject(root, "schemas"),
                optionalObject(root, "queue-overrides"), optionalObject(root, "activity-queue-overrides"),
                text(root, "start-context-schema", null),
                root.has("package-child-queues") ? optionalObject(root, "package-child-queues") : null,
                optionalObject(root, "configuration-schemas"));
    }

    WorkflowInput compileForStart(ObjectNode context) throws IOException {
        validateStartContext(context);
        return compile(context);
    }

    void validateStartContext(ObjectNode context) {
        if (startContextSchema != null) {
            new ReleaseServices(this).validate(startContextSchema, context);
        }
    }

    WorkflowInput compile(ObjectNode context) throws IOException {
        if (scenario == null) {
            throw new IllegalArgumentException("scenario is required for this command");
        }
        WorkflowInput input = packageChildQueues == null
                ? ScenarioCompiler.compile(scenario, context, queueOverrides, activityQueues)
                : ScenarioCompiler.compilePackage(scenario, context, packageChildQueues);
        for (String activity : ScenarioCompiler.usedActivities(input.steps())) {
            boolean local = text(activityQueues, activity, queue).equals(queue);
            if (local && !bindings.has(activity)) {
                throw new IllegalArgumentException("No activity binding for " + activity);
            }
        }
        return input;
    }
}
