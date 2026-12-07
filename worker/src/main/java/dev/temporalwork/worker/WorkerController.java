package dev.temporalwork.worker;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.shared.ScenarioBundle;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.util.List;

import static dev.temporalwork.plugin.JsonValues.JSON;
import static org.springframework.http.HttpStatus.*;

@RestController
@Tag(name = "Worker")
final class WorkerController {
    private static final String ZIP = "application/zip";
    private static final String YAML = "application/yaml";
    private static final String LEGACY_YAML = "application/x-yaml";

    private final WorkerRuntime runtime;
    private final WorkerHttpRequest requests;

    WorkerController(WorkerRuntime runtime, WorkerHttpRequest requests) {
        this.runtime = runtime;
        this.requests = requests;
    }

    @GetMapping("/health/live")
    Liveness live() {
        return new Liveness("UP");
    }

    @GetMapping({"/health", "/health/ready"})
    ResponseEntity<Readiness> ready() {
        WorkerHost worker = runtime.current();
        boolean ready = worker != null && worker.ready();
        String state = worker == null ? "EMPTY" : ready ? "RUNNING" : "DEGRADED";
        return ResponseEntity.status(ready ? OK : SERVICE_UNAVAILABLE)
                .body(new Readiness(ready ? "UP" : "DOWN", state));
    }

    @GetMapping("/info")
    WorkerInfo info() {
        WorkerHost worker = runtime.current();
        if (worker == null) return new WorkerInfo("EMPTY", null, null, false, null);
        boolean ready = worker.ready();
        return new WorkerInfo(ready ? "RUNNING" : "DEGRADED", worker.release.queue(), worker.release.namespace(), ready,
                runtime.packageSha256());
    }

    @GetMapping(value = "/api/v1/scenario", produces = YAML)
    String scenario(@RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization) {
        requests.authorizeWhenConfigured(authorization);
        WorkerHost worker = runtime.current();
        if (worker == null || worker.scenarioSource == null) {
            throw new ResponseStatusException(NOT_FOUND, "No scenario loaded");
        }
        return worker.scenarioSource;
    }

    @GetMapping("/api/v1/activities")
    List<String> activities() {
        WorkerHost worker = runtime.current();
        return worker == null ? List.of() : worker.activities();
    }

    @Operation(summary = "Inspect loaded configuration with credentials excluded")
    @GetMapping("/api/v1/configuration")
    ObjectNode configuration(@RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization) {
        requests.authorizeWhenConfigured(authorization);
        return WorkerInspection.configuration(runtime.current());
    }

    @Operation(summary = "Check Temporal, configured services, and message destinations")
    @GetMapping("/api/v1/dependencies")
    ObjectNode dependencies(@RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization) {
        requests.authorizeWhenConfigured(authorization);
        return WorkerInspection.dependencies(runtime);
    }

    @Operation(summary = "Load a scenario ZIP and start polling Temporal")
    @PostMapping(value = "/api/v1/scenario/package", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    @ResponseStatus(CREATED)
    WorkerInfo installPackage(@RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization,
                              @RequestPart("file") MultipartFile file) throws Exception {
        requests.authorizeWhenConfigured(authorization);
        if (file.getSize() > ScenarioBundle.SOURCE_LIMIT) {
            throw new ResponseStatusException(PAYLOAD_TOO_LARGE, "Scenario ZIP exceeds size limit");
        }
        runtime.installPackage(file.getBytes());
        return info();
    }

    @PostMapping(value = "/api/v1/scenario", consumes = {ZIP, YAML, LEGACY_YAML})
    @ResponseStatus(CREATED)
    WorkerInfo load(HttpServletRequest request,
                    @RequestParam(name = "manifest", defaultValue = "release.yaml") String manifest) throws Exception {
        requests.authorize(request.getHeader(HttpHeaders.AUTHORIZATION));
        boolean zip = isZip(request);
        runtime.upload(readUpload(request, zip ? ScenarioBundle.RELEASE_LIMIT : WorkerHttpRequest.DOCUMENT_LIMIT), zip, manifest);
        return info();
    }

    @PostMapping(value = "/api/v1/scenario/import", consumes = {ZIP, YAML, LEGACY_YAML})
    @ResponseStatus(CREATED)
    WorkerInfo importScenario(HttpServletRequest request, @RequestParam(name = "entry", required = false) String entry,
                              @RequestParam(name = "task_queue", required = false) String taskQueue) throws Exception {
        requests.authorize(request.getHeader(HttpHeaders.AUTHORIZATION));
        boolean zip = isZip(request);
        runtime.importScenario(readUpload(request, zip ? ScenarioBundle.SOURCE_LIMIT : WorkerHttpRequest.DOCUMENT_LIMIT),
                zip, entry, taskQueue);
        return info();
    }

    @Operation(summary = "Start a workflow from the loaded scenario")
    @PostMapping(value = "/api/v1/workflows", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(ACCEPTED)
    WorkflowStarted startWorkflow(@RequestBody WorkflowRequest input) {
        WorkerHost worker = runtime.current();
        if (worker == null || worker.scenarioSource == null) {
            throw new ResponseStatusException(CONFLICT, "No scenario loaded");
        }
        if (input.workflowId() == null || input.workflowId().isBlank()) {
            throw new IllegalArgumentException("workflow_id is required");
        }
        var execution = worker.startWorkflow(input.workflowId(), input.context() == null ? JSON.objectNode() : input.context());
        return new WorkflowStarted(execution.getWorkflowId(), execution.getRunId());
    }

    private static boolean isZip(HttpServletRequest request) {
        return MediaType.parseMediaType(request.getContentType()).isCompatibleWith(MediaType.valueOf(ZIP));
    }

    private static byte[] readUpload(HttpServletRequest request, int limit) throws IOException {
        return WorkerHttpRequest.readBody(request.getInputStream(), request.getContentLengthLong(), limit);
    }

    record Liveness(String status) {}

    record Readiness(String status, String state) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record WorkerInfo(String state, @JsonProperty("task_queue") String taskQueue, String namespace, boolean ready,
                      @JsonProperty("release_sha256") String releaseSha256) {}

    record WorkflowRequest(@JsonProperty("workflow_id") String workflowId, ObjectNode context) {}

    record WorkflowStarted(@JsonProperty("workflow_id") String workflowId, @JsonProperty("run_id") String runId) {}
}
