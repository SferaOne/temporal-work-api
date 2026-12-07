package dev.temporalwork.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.PermanentActivityException;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.regex.Pattern;

import static dev.temporalwork.plugin.JsonValues.JSON;
import static dev.temporalwork.plugin.JsonValues.requiredText;

final class FileArtifactStore {
    private static final Pattern RUN_ID = Pattern.compile("[a-zA-Z0-9_-]+");
    private static final Pattern ARTIFACT_ID = Pattern.compile("[0-9a-f]{64}(?:\\.eml)?");
    private final Path root;

    FileArtifactStore(Path root) {
        this.root = root.toAbsolutePath().normalize();
    }

    ObjectNode store(String runId, String name, String contentType, byte[] contents) throws IOException {
        if (name.isBlank() || name.equals(".") || name.equals("..")
                || name.indexOf('/') >= 0 || name.indexOf('\\') >= 0
                || name.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid artifact filename");
        }

        Path directory = scope(runId);
        String id = digest(contents) + ("message/rfc822".equals(contentType) ? ".eml" : "");
        Path target = directory.resolve(id);
        if (!Files.isRegularFile(target) || Files.isSymbolicLink(target)) {
            Path temporary = Files.createTempFile(directory, "write-", ".tmp");
            try {
                Files.write(temporary, contents);
                try {
                    Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                } catch (AtomicMoveNotSupportedException unavailable) {
                    Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
                }
            } finally {
                Files.deleteIfExists(temporary);
            }
        }
        return JSON.objectNode().put("id", id).put("name", name).put("content_type", contentType)
                .put("size", contents.length);
    }

    byte[] read(String runId, JsonNode reference) throws IOException {
        String id = requiredText(reference, "id");
        if (!ARTIFACT_ID.matcher(id).matches()) {
            throw new IllegalArgumentException("Invalid artifact id");
        }
        Path directory = scope(runId);
        Path file = directory.resolve(id);
        if (Files.isSymbolicLink(file) || !Files.isRegularFile(file)) {
            throw new PermanentActivityException("Artifact is unavailable in the current Workflow Run: " + id);
        }
        return Files.readAllBytes(file);
    }

    private Path scope(String runId) throws IOException {
        if (!RUN_ID.matcher(runId).matches()) {
            throw new IllegalArgumentException("Invalid Workflow Run ID");
        }
        Path realRoot = Files.createDirectories(root).toRealPath();
        Path directory = Files.createDirectories(realRoot.resolve(runId)).toRealPath();
        if (!directory.getParent().equals(realRoot)) {
            throw new IllegalArgumentException("Artifact directory escapes its storage root");
        }
        return directory;
    }

    private static String digest(byte[] contents) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(contents));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
