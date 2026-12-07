package dev.temporalwork.plugin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.function.UnaryOperator;

public interface ActivityServices {
    ObjectNode connection(String name);

    String environmentVariable(String name);

    /** Credentials selected by the operation and resolved in the worker environment. */
    default ObjectNode credentials(String account) {
        throw new UnsupportedOperationException("Credential accounts are not available");
    }

    byte[] resource(String relativePath) throws IOException;

    /** Compiles a JSON transformation from a resource in this release. */
    default UnaryOperator<JsonNode> transform(String relativePath) throws IOException {
        throw new UnsupportedOperationException("JSON transformations are not available");
    }

    /** Returns a JSON reference. File contents stay outside the Workflow history. */
    default ObjectNode saveArtifact(ActivityRequest request, String fileName, String contentType, byte[] contents)
            throws IOException {
        throw new UnsupportedOperationException("Artifact storage is not available");
    }

    default byte[] readArtifact(ActivityRequest request, JsonNode artifact) throws IOException {
        throw new UnsupportedOperationException("Artifact storage is not available");
    }

    void requireSchema(String reference);

    void validate(String reference, JsonNode value) throws PermanentActivityException;
}
