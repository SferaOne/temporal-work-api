package dev.temporalwork.plugin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.LinkedHashMap;
import java.util.Map;

import static dev.temporalwork.plugin.JsonValues.*;

public final class Publication {
    private final ActivityServices services;
    private final JsonNode payload;
    private final JsonNode eventId;
    private final ObjectNode headers;
    private final String schema;
    private final String resultKey;

    public Publication(ObjectNode config, ActivityServices services) {
        this.services = services;
        payload = config.path("payload").deepCopy();
        if (payload.isMissingNode()) {
            throw new IllegalArgumentException("payload is required");
        }
        eventId = config.path("event-id").deepCopy();
        headers = optionalObject(config, "headers").deepCopy();
        schema = text(config, "message-schema", null);
        if (schema != null) {
            services.requireSchema(schema);
        }
        resultKey = text(config, "result-key", null);
    }

    public Message resolveMessage(ActivityRequest request) {
        JsonNode value = resolve(payload, request.context());
        if (schema != null) {
            services.validate(schema, value);
        }
        String id = eventId.isMissingNode() ? request.eventId()
                : scalarText(resolve(eventId, request.context()), "event-id");
        if (id.isBlank()) {
            throw new PermanentActivityException("event-id must be non-empty");
        }
        Map<String, String> messageHeaders = new LinkedHashMap<>();
        headers.properties().forEach(entry -> messageHeaders.put(entry.getKey(),
                scalarText(resolve(entry.getValue(), request.context()), entry.getKey())));
        messageHeaders.put("event_id", id);
        return new Message(id, value.toString(), Map.copyOf(messageHeaders));
    }

    public JsonNode result(ObjectNode value) {
        return wrap(value, resultKey);
    }

    public record Message(String eventId, String json, Map<String, String> headers) {}
}
