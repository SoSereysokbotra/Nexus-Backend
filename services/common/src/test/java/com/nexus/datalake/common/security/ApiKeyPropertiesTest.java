package com.nexus.datalake.common.security;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ApiKeyPropertiesTest {

    private static ApiKeyProperties properties() {
        ApiKeyProperties properties = new ApiKeyProperties();
        properties.getApiKeys().setSimulator("simulator-key");
        properties.getApiKeys().setExtractor("extractor-key");
        properties.getApiKeys().setAdmin("admin-key");
        return properties;
    }

    @Test
    void resolvesEveryConfiguredRole() {
        ApiKeyProperties properties = properties();

        assertThat(properties.roleFor("simulator-key")).contains(ApiKeyRole.SIMULATOR);
        assertThat(properties.roleFor("extractor-key")).contains(ApiKeyRole.EXTRACTOR);
        assertThat(properties.roleFor("admin-key")).contains(ApiKeyRole.ADMIN);
    }

    @Test
    void rejectsUnknownAndBlankKeys() {
        ApiKeyProperties properties = properties();

        assertThat(properties.roleFor("not-a-key")).isEmpty();
        assertThat(properties.roleFor("")).isEmpty();
        assertThat(properties.roleFor("   ")).isEmpty();
        assertThat(properties.roleFor(null)).isEmpty();
    }

    @Test
    void keysAreCaseSensitive() {
        assertThat(properties().roleFor("Simulator-Key")).isEmpty();
    }

    @Test
    void blankConfiguredKeysAreTreatedAsMissing() {
        ApiKeyProperties properties = new ApiKeyProperties();
        properties.getApiKeys().setSimulator("");
        properties.getApiKeys().setExtractor(null);

        assertThat(properties.roleFor("")).isEmpty();
        assertThat(properties.roleFor("anything")).isEmpty();
        assertThat(properties.keyFor(ApiKeyRole.SIMULATOR)).isEmpty();
    }

    @Test
    void roleValuesMatchTheSpecification() {
        assertThat(ApiKeyRole.SIMULATOR.value()).isEqualTo("simulator");
        assertThat(ApiKeyRole.EXTRACTOR.value()).isEqualTo("extractor");
        assertThat(ApiKeyRole.ADMIN.value()).isEqualTo("admin");
        assertThat(ApiKeyRole.ADMIN.authority()).isEqualTo("ROLE_ADMIN");
        assertThat(ApiKeyRole.ANALYST.value()).isEqualTo("analyst");
        assertThat(ApiKeyRole.SUPPORT_AGENT.value()).isEqualTo("support_agent");
        assertThat(ApiKeyRole.SUPPORT_AGENT.authority()).isEqualTo("ROLE_SUPPORT_AGENT");
        assertThat(ApiKeyRole.fromValue("support_agent")).contains(ApiKeyRole.SUPPORT_AGENT);
        assertThat(ApiKeyRole.fromValue("Extractor")).contains(ApiKeyRole.EXTRACTOR);
        assertThat(ApiKeyRole.fromValue("unknown")).isEmpty();
    }
}
