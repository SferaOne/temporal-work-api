package dev.temporalwork.shared;

import jakarta.servlet.http.HttpServletRequest;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk;

import java.util.Map;

public final class Telemetry {
    private static volatile OpenTelemetry current = OpenTelemetry.noop();
    private static final TextMapGetter<HttpServletRequest> HEADERS = new TextMapGetter<>() {
        @Override public Iterable<String> keys(HttpServletRequest value) {
            return java.util.Collections.list(value.getHeaderNames());
        }

        @Override public String get(HttpServletRequest value, String key) {
            return value == null ? null : value.getHeader(key);
        }
    };

    private Telemetry() {}

    public static OpenTelemetrySdk open(String name) {
        Map<String, String> environment = System.getenv();
        boolean endpoint = environment.keySet().stream().anyMatch(key -> key.startsWith("OTEL_EXPORTER_OTLP")
                && key.endsWith("ENDPOINT") && !environment.get(key).isBlank());
        String transport = endpoint ? "otlp" : "none";
        OpenTelemetrySdk sdk = AutoConfiguredOpenTelemetrySdk.builder().disableShutdownHook()
                .addPropertiesSupplier(() -> Map.of(
                        "otel.service.name", name,
                        "otel.metrics.exporter", transport,
                        "otel.traces.exporter", transport,
                        "otel.logs.exporter", "none",
                        "otel.exporter.otlp.protocol", "http/protobuf",
                        "otel.propagators", "tracecontext"))
                .build().getOpenTelemetrySdk();
        current = sdk;
        return sdk;
    }

    public static Span workflowEvent(String event) {
        return current.getTracer("temporal-work-api").spanBuilder("temporal.workflow." + event).startSpan();
    }

    public static Span activity(String type) {
        return current.getTracer("temporal-work-api").spanBuilder("temporal.activity")
                .setAttribute("temporal.activity.type", type).startSpan();
    }

    public static DoubleHistogram httpDuration() {
        return current.getMeter("temporal-work-api").histogramBuilder("http.server.request.duration")
                .setUnit("s").build();
    }

    public static Span request(HttpServletRequest exchange, String route) {
        Context context = current.getPropagators().getTextMapPropagator().extract(Context.current(), exchange, HEADERS);
        return current.getTracer("temporal-work-api").spanBuilder(exchange.getMethod() + " " + route)
                .setSpanKind(SpanKind.SERVER).setParent(context)
                .setAttribute("http.request.method", exchange.getMethod())
                .setAttribute("http.route", route).startSpan();
    }

    public static void finish(Span span, DoubleHistogram histogram, String route, long started, int status) {
        span.setAttribute("http.response.status_code", status);
        if (status >= 500) {
            span.setStatus(StatusCode.ERROR);
        }
        histogram.record((System.nanoTime() - started) / 1_000_000_000.0, Attributes.of(
                AttributeKey.stringKey("http.route"), route,
                AttributeKey.longKey("http.response.status_code"), (long) status));
        span.end();
    }
}
