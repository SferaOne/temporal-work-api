package dev.temporalwork.shared;

import ch.qos.logback.classic.Level;
import org.slf4j.LoggerFactory;

import java.util.Locale;
import java.util.Set;

public final class Logging {
    private Logging() {}

    public static void level(String value) {
        String name = value.strip().toUpperCase(Locale.ROOT);
        if (!Set.of("INFO", "DEBUG", "ERROR").contains(name)) {
            throw new IllegalArgumentException("Supported log levels: info, debug, error");
        }
        for (String logger : Set.of("dev.temporalwork", "org.pf4j")) {
            ((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(logger)).setLevel(Level.valueOf(name));
        }
        ((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME))
                .setLevel(name.equals("DEBUG") ? Level.INFO : Level.valueOf(name));
    }
}
