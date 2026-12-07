package dev.temporalwork.worker;

import dev.temporalwork.plugin.PermanentActivityException;
import io.temporal.client.WorkflowExecutionAlreadyStarted;
import org.pf4j.PluginRuntimeException;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.multipart.MaxUploadSizeExceededException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.RequestBodyAdviceAdapter;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Type;

import static org.springframework.http.HttpStatus.CONFLICT;
import static org.springframework.http.HttpStatus.PAYLOAD_TOO_LARGE;

@RestControllerAdvice
final class WorkerApiAdvice extends RequestBodyAdviceAdapter {
    private final WorkerHttpRequest requests;

    WorkerApiAdvice(WorkerHttpRequest requests) {
        this.requests = requests;
    }

    @Override
    public boolean supports(MethodParameter parameter, Type targetType,
                            Class<? extends HttpMessageConverter<?>> converterType) {
        return targetType == WorkerController.WorkflowRequest.class;
    }

    @Override
    public HttpInputMessage beforeBodyRead(HttpInputMessage input, MethodParameter parameter, Type targetType,
                                           Class<? extends HttpMessageConverter<?>> converterType) throws IOException {
        var headers = input.getHeaders();
        requests.authorizeWhenConfigured(headers.getFirst(HttpHeaders.AUTHORIZATION));
        byte[] body = WorkerHttpRequest.readBody(input.getBody(), headers.getContentLength(), WorkerHttpRequest.DOCUMENT_LIMIT);
        return new HttpInputMessage() {
            @Override
            public InputStream getBody() { return new ByteArrayInputStream(body); }

            @Override
            public HttpHeaders getHeaders() { return headers; }
        };
    }

    @Override
    public Object handleEmptyBody(Object body, HttpInputMessage input, MethodParameter parameter, Type targetType,
                                  Class<? extends HttpMessageConverter<?>> converterType) {
        requests.authorizeWhenConfigured(input.getHeaders().getFirst(HttpHeaders.AUTHORIZATION));
        return body;
    }

    @ExceptionHandler({IllegalArgumentException.class, IOException.class, PermanentActivityException.class, PluginRuntimeException.class})
    ResponseEntity<ApiError> invalid(Exception error) {
        return ResponseEntity.badRequest().body(new ApiError(error.getMessage() == null ? "Invalid release" : error.getMessage()));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<ApiError> invalidJson() {
        return ResponseEntity.badRequest().body(new ApiError("Invalid workflow request JSON"));
    }

    @ExceptionHandler(WorkflowExecutionAlreadyStarted.class)
    ResponseEntity<ApiError> duplicateWorkflow() {
        return ResponseEntity.status(CONFLICT).body(new ApiError("Workflow is already running"));
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<ApiError> status(ResponseStatusException error) {
        return ResponseEntity.status(error.getStatusCode()).headers(error.getHeaders()).body(new ApiError(error.getReason()));
    }

    @ExceptionHandler(MaxUploadSizeExceededException.class)
    ResponseEntity<ApiError> oversized() {
        return ResponseEntity.status(PAYLOAD_TOO_LARGE).body(new ApiError("Scenario ZIP exceeds size limit"));
    }

    record ApiError(String error) {}
}
