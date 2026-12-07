package dev.temporalwork.worker;

import dev.temporalwork.shared.GelfAppender;
import dev.temporalwork.shared.Logging;
import dev.temporalwork.shared.Telemetry;
import dev.temporalwork.shared.TelemetryFilter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import org.springframework.boot.autoconfigure.web.ServerProperties;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.context.WebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.context.event.EventListener;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({WorkerProperties.class, ServerProperties.class})
class WorkerConfiguration {

    private final WorkerProperties properties;

    WorkerConfiguration(WorkerProperties properties) {
        this.properties = properties;
    }

    @Bean
    @DependsOn("telemetry")
    TelemetryFilter telemetryFilter() { return new TelemetryFilter(); }

    @Bean
    OpenTelemetrySdk telemetry() { return Telemetry.open("temporal-worker"); }

    @Bean(destroyMethod = "close")
    AutoCloseable graylog() {
        Logging.level(properties.log().level());
        var appender = GelfAppender.configure("temporal-worker");
        return appender == null ? () -> {} : appender;
    }

    @Bean(destroyMethod = "close")
    @DependsOn({"telemetry", "graylog"})
    WorkerRuntime runtime(ServerProperties server) throws Exception {
        if (server.getAddress() != null && !server.getAddress().isLoopbackAddress()
                && properties.load().token().isBlank()) {
            throw new IllegalArgumentException("WORKER_LOAD_TOKEN is required outside loopback");
        }
        String manifest = properties.manifest();
        String packagePath = properties.scenario().zip();
        if (!manifest.isBlank() && !packagePath.isBlank()) {
            throw new IllegalArgumentException("Configure only one startup scenario");
        }

        var allowedPlugins = Arrays.stream(properties.allowedPluginSha256().split(","))
                .map(value -> value.strip().toLowerCase(Locale.ROOT))
                .filter(value -> !value.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
        var catalogSettings = properties.activity().catalog();
        var remoteCatalog = RemoteActivityCatalog.configured(catalogSettings.url(), catalogSettings.lock());
        String stateDirectory = properties.scenario().stateDir();
        var runtime = new WorkerRuntime(properties.version(), properties.activity().library(), properties.task().queue(),
                Path.of(properties.release().root()), allowedPlugins, remoteCatalog,
                stateDirectory.isBlank() ? null : Path.of(stateDirectory).toAbsolutePath().normalize());
        if (!packagePath.isBlank()) runtime.startZip(Path.of(packagePath));
        else if (!manifest.isBlank()) runtime.start(Path.of(manifest));
        else runtime.restorePackage();
        return runtime;
    }

    @EventListener
    void writePort(ApplicationReadyEvent event) throws Exception {
        if (!(event.getApplicationContext() instanceof WebServerApplicationContext context)) return;
        String notice = properties.health().file();
        if (notice.isBlank()) return;
        Path target = Path.of(notice).toAbsolutePath();
        Path temp = Files.createTempFile(target.getParent(), "port-", ".tmp");
        try {
            Files.writeString(temp, Integer.toString(context.getWebServer().getPort()));
            Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
    }
}
