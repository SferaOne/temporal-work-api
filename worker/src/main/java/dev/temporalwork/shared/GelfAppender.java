package dev.temporalwork.shared;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public final class GelfAppender extends UnsynchronizedAppenderBase<ILoggingEvent> implements AutoCloseable {
    private final URI endpoint;
    private final String service;
    private final String source;
    private final String tokenHeader;
    private final String token;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final AtomicLong dropped = new AtomicLong();
    private final ThreadPoolExecutor sender = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(256), Thread.ofPlatform().daemon().name("graylog-gelf").factory(),
            (task, executor) -> dropped.incrementAndGet());

    private GelfAppender(URI endpoint, String service) {
        this.endpoint = endpoint;
        this.service = service;
        source = System.getenv().getOrDefault("GRAYLOG_SOURCE",
                System.getenv().getOrDefault("HOSTNAME", service));
        tokenHeader = System.getenv().getOrDefault("GRAYLOG_HEADER_NAME", "Authorization");
        token = System.getenv("GRAYLOG_HEADER_VALUE");
    }

    public static GelfAppender configure(String service) {
        String url = System.getenv("GRAYLOG_GELF_URL");
        if (url == null || url.isBlank()) return null;
        URI endpoint = URI.create(url);
        if (endpoint.getHost() == null || endpoint.getUserInfo() != null ||
                !("http".equals(endpoint.getScheme()) || "https".equals(endpoint.getScheme()))) {
            throw new IllegalArgumentException("GRAYLOG_GELF_URL must be an HTTP(S) GELF endpoint");
        }
        var appender = new GelfAppender(endpoint, service);
        var context = (LoggerContext) LoggerFactory.getILoggerFactory();
        appender.setContext(context);
        appender.setName("GRAYLOG");
        appender.start();
        context.getLogger(Logger.ROOT_LOGGER_NAME).addAppender(appender);
        return appender;
    }

    @Override protected void append(ILoggingEvent event) {
        var payload = Documents.JSON.createObjectNode()
                .put("version", "1.1").put("host", source)
                .put("short_message", event.getFormattedMessage())
                .put("timestamp", event.getTimeStamp() / 1000.0)
                .put("level", switch (event.getLevel().toInt()) {
                    case 40000 -> 3;
                    case 30000 -> 4;
                    case 20000 -> 6;
                    default -> 7;
                })
                .put("_logger", event.getLoggerName()).put("_service", service);
        var keyValues = event.getKeyValuePairs();
        if (keyValues != null) keyValues.forEach(pair -> payload.put("_" + pair.key, String.valueOf(pair.value)));
        var span = io.opentelemetry.api.trace.Span.current().getSpanContext();
        if (span.isValid()) payload.put("_trace_id", span.getTraceId()).put("_span_id", span.getSpanId());
        sender.execute(() -> {
            try {
                HttpRequest.Builder request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(3))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(payload.toString()));
                if (token != null && !token.isBlank()) request.header(tokenHeader, token);
                var response = client.send(request.build(), HttpResponse.BodyHandlers.discarding());
                if (response.statusCode() / 100 != 2) failure();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (Exception ignored) {
                failure();
            }
        });
    }

    private void failure() {
        long count = dropped.incrementAndGet();
        if (count == 1 || count % 100 == 0) addWarn("GELF delivery failures or dropped events: " + count);
    }

    @Override public void close() {
        ((LoggerContext) getContext()).getLogger(Logger.ROOT_LOGGER_NAME).detachAppender(this);
        stop();
        sender.shutdown();
        try {
            if (!sender.awaitTermination(2, TimeUnit.SECONDS)) sender.shutdownNow();
        } catch (InterruptedException failure) {
            sender.shutdownNow();
            Thread.currentThread().interrupt();
        }
        client.close();
    }
}
