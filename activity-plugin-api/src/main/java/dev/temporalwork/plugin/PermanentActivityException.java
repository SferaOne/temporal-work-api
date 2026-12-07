package dev.temporalwork.plugin;

public final class PermanentActivityException extends RuntimeException {
    public PermanentActivityException(String message) {
        super(message);
    }

    public PermanentActivityException(String message, Throwable cause) {
        super(message, cause);
    }
}
