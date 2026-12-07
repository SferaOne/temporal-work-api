package dev.temporalwork.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.ActivityServices;

import java.io.IOException;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpRequest.BodyPublishers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static dev.temporalwork.plugin.JsonValues.*;

final class MultipartBody {
    private static final List<String> TYPES = List.of("text", "json", "resource", "artifact");
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final List<Part> parts = new ArrayList<>();
    private final ActivityServices services;

    MultipartBody(ObjectNode fields, ActivityServices services) throws IOException {
        if (fields.isEmpty()) {
            throw new IllegalArgumentException("multipart must contain at least one field");
        }
        this.services = services;
        for (var entry : fields.properties()) {
            String name = headerParameter(entry.getKey());
            ObjectNode field = object(entry.getValue(), "multipart." + name);
            List<String> types = TYPES.stream().filter(field::has).toList();
            if (types.size() != 1) {
                throw new IllegalArgumentException("Multipart field " + name + " needs text, json, resource or artifact");
            }
            String type = types.getFirst();
            byte[] contents = null;
            String filename = null;
            if (type.equals("resource")) {
                String resource = requiredText(field, "resource");
                contents = services.resource(resource);
                filename = headerParameter(text(field, "filename", Path.of(resource).getFileName().toString()));
            }
            parts.add(new Part(name, type, field.get(type), text(field, "content-type", null), filename, contents));
        }
    }

    static String newBoundary() {
        return "temporal-" + UUID.randomUUID();
    }

    BodyPublisher publisher(ActivityRequest request, JsonNode item, String boundary) throws IOException {
        List<BodyPublisher> body = new ArrayList<>();
        for (Part part : parts) {
            String filename = part.filename();
            String contentType = part.contentType();
            byte[] contents = part.contents();
            if (part.type().equals("artifact")) {
                JsonNode artifact = resolve(part.template(), request.context(), item);
                filename = headerParameter(requiredText(artifact, "name"));
                contentType = contentType == null ? requiredText(artifact, "content_type") : contentType;
                contents = services.readArtifact(request, artifact);
            } else if (contents == null) {
                JsonNode value = resolve(part.template(), request.context(), item);
                contents = part.type().equals("json") ? MAPPER.writeValueAsBytes(value)
                        : scalarText(value, part.name()).getBytes(StandardCharsets.UTF_8);
            }

            if (contentType == null) {
                contentType = filename == null ? "text/plain; charset=UTF-8" : "application/octet-stream";
            }
            if (contentType.chars().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException("Invalid MIME type for multipart field " + part.name());
            }
            body.add(BodyPublishers.ofString("--" + boundary + "\r\nContent-Disposition: form-data; name=\""
                    + part.name() + "\"" + (filename == null ? "" : "; filename=\"" + filename + "\"")
                    + "\r\nContent-Type: " + contentType + "\r\n\r\n"));
            body.add(BodyPublishers.ofByteArray(contents));
            body.add(BodyPublishers.ofString("\r\n"));
        }
        body.add(BodyPublishers.ofString("--" + boundary + "--\r\n"));
        return BodyPublishers.concat(body.toArray(BodyPublisher[]::new));
    }

    private static String headerParameter(String value) {
        if (value.isBlank() || value.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid multipart field name or filename");
        }
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private record Part(String name, String type, JsonNode template, String contentType, String filename,
                        byte[] contents) {}
}
