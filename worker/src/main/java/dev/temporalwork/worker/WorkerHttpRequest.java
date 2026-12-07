package dev.temporalwork.worker;

import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

import static org.springframework.http.HttpStatus.FORBIDDEN;
import static org.springframework.http.HttpStatus.PAYLOAD_TOO_LARGE;
import static org.springframework.http.HttpStatus.UNAUTHORIZED;

@Component
final class WorkerHttpRequest {
    static final int DOCUMENT_LIMIT = 1024 * 1024;

    private final String token;

    WorkerHttpRequest(WorkerProperties properties) {
        this.token = properties.load().token();
    }

    void authorizeWhenConfigured(String authorization) {
        if (!token.isBlank()) authorize(authorization);
    }

    void authorize(String authorization) {
        if (token.isBlank()) {
            throw new ResponseStatusException(FORBIDDEN, "Configure WORKER_LOAD_TOKEN to enable uploads");
        }
        if (authorization == null || !MessageDigest.isEqual(authorization.getBytes(StandardCharsets.UTF_8),
                ("Bearer " + token).getBytes(StandardCharsets.UTF_8))) {
            throw new ResponseStatusException(UNAUTHORIZED, "Invalid worker token");
        }
    }

    static byte[] readBody(InputStream input, long contentLength, int limit) throws IOException {
        if (contentLength > limit) {
            throw new ResponseStatusException(PAYLOAD_TOO_LARGE, "Request body exceeds size limit");
        }
        byte[] bytes = input.readNBytes(limit + 1);
        if (bytes.length > limit) {
            throw new ResponseStatusException(PAYLOAD_TOO_LARGE, "Request body exceeds size limit");
        }
        return bytes;
    }
}
