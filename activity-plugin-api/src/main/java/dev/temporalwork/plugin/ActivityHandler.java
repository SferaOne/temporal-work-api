package dev.temporalwork.plugin;

import com.fasterxml.jackson.databind.JsonNode;

/** A handler is shared by activity attempts and must support concurrent execution. */
@FunctionalInterface
public interface ActivityHandler extends AutoCloseable {
    JsonNode execute(ActivityRequest request) throws Exception;

    default boolean acceptsRequestConfig() {
        return false;
    }

    default JsonNode destinationStatus() throws Exception { return null; }

    @Override
    default void close() throws Exception {}
}
