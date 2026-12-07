package dev.temporalwork.shared;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;

public final class TelemetryFilter implements Filter {
    private final io.opentelemetry.api.metrics.DoubleHistogram duration = Telemetry.httpDuration();

    @Override
    public void doFilter(ServletRequest rawRequest, ServletResponse rawResponse, FilterChain chain)
            throws IOException, ServletException {
        var request = (HttpServletRequest) rawRequest;
        var response = (HttpServletResponse) rawResponse;
        String route = request.getRequestURI().replaceAll("/[0-9a-fA-F-]{36}(?=/|$)", "/{id}")
                .replaceAll("/[0-9]+(?=/|$)", "/{version}");
        if (!route.matches("[A-Za-z0-9/_{}.-]{1,120}")) route = "unmatched";
        var span = Telemetry.request(request, route);
        long started = System.nanoTime();
        int status = 500;
        try (var ignored = span.makeCurrent()) {
            chain.doFilter(request,response);
            status = response.getStatus();
        } finally {
            Telemetry.finish(span,duration,route,started,status);
        }
    }
}
