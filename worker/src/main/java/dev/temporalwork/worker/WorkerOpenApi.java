package dev.temporalwork.worker;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.springdoc.core.customizers.OpenApiCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class WorkerOpenApi {
    @Bean OpenAPI workerApi(WorkerProperties properties) {
        var api = new OpenAPI().info(new Info().title("Temporal Worker API").version("v1"));
        if (!properties.load().token().isBlank()) api.components(new Components().addSecuritySchemes("workerToken",
                new SecurityScheme().type(SecurityScheme.Type.HTTP).scheme("bearer")));
        return api;
    }

    @Bean OpenApiCustomizer workerApiAuth(WorkerProperties properties) {
        return api -> {
            if (properties.load().token().isBlank()) return;
            api.getPaths().forEach((path, item) -> {
                if (path.startsWith("/api/v1/") && !path.equals("/api/v1/activities")) {
                    item.readOperations().forEach(operation -> operation.addSecurityItem(new SecurityRequirement().addList("workerToken")));
                }
            });
        };
    }
}
