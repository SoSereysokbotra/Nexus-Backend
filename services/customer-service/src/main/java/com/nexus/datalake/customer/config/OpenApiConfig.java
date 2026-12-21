package com.nexus.datalake.customer.config;

import java.util.List;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import io.swagger.v3.oas.models.servers.Server;
import org.springdoc.core.models.GroupedOpenApi;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * OpenAPI metadata and the two documents (spec §11, §14, §15.4.4).
 *
 * <p>v1 and v2 are separate springdoc groups: {@code /v3/api-docs.yaml/v1} and
 * {@code /v3/api-docs.yaml/v2}. The ungrouped document is off
 * ({@code springdoc.enable-default-api-docs=false}). Each group gets a new Info object, so
 * a text change in one version cannot touch the other. The exported documents are diffed
 * against contracts/ in CI, so the document must be identical on every run: a fixed
 * relative server URL replaces springdoc's default, which would contain the (random) port
 * of whatever process served it.
 */
@Configuration(proxyBeanMethods = false)
public class OpenApiConfig {

    private static final String API_KEY_SCHEME = "apiKey";

    @Bean
    GroupedOpenApi customerServiceV1OpenApi() {
        return GroupedOpenApi.builder()
                .group("v1")
                .pathsToMatch("/v1/**")
                .addOpenApiCustomizer(openApi -> configure(openApi, v1Info()))
                .build();
    }

    @Bean
    GroupedOpenApi customerServiceV2OpenApi() {
        return GroupedOpenApi.builder()
                .group("v2")
                .pathsToMatch("/v2/**")
                .addOpenApiCustomizer(openApi -> configure(openApi, v2Info()))
                .build();
    }

    private static void configure(OpenAPI openApi, Info info) {
        openApi.setInfo(info);
        openApi.setServers(List.of(new Server().url("/")));
        Components components = openApi.getComponents() != null ? openApi.getComponents() : new Components();
        components.addSecuritySchemes(API_KEY_SCHEME, new SecurityScheme()
                .type(SecurityScheme.Type.APIKEY)
                .in(SecurityScheme.In.HEADER)
                .name("Authorization")
                .description("`ApiKey <simulator key>`"));
        openApi.setComponents(components);
        openApi.addSecurityItem(new SecurityRequirement().addList(API_KEY_SCHEME));
    }

    private static Info v1Info() {
        return new Info()
                .title("customer-service API")
                .version("v1")
                .description("Customer Management System of Nexus Insurance (crm_db). "
                        + "v1 checks only that email is non-blank, not its format (spec §4.2).");
    }

    private static Info v2Info() {
        return new Info()
                .title("customer-service API")
                .version("v2")
                .description("Customer Management System of Nexus Insurance (crm_db). "
                        + "v2 validates the email format on create and on patch when email is present, "
                        + "with the CUS-002 rule (spec §4.2, §11).");
    }
}
