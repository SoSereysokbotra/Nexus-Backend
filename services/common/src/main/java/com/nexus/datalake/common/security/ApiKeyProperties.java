package com.nexus.datalake.common.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Optional;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;

/**
 * API keys configured for the service, one key per role (§13):
 *
 * <pre>
 * nexus:
 *   security:
 *     api-keys:
 *       simulator: ${SIMULATOR_API_KEY}
 *       extractor: ${EXTRACTOR_API_KEY}
 *       admin: ${ADMIN_API_KEY}
 *       analyst: ${ANALYST_API_KEY}            # data-api-service only
 *       support-agent: ${SUPPORT_AGENT_API_KEY}
 * </pre>
 *
 * A role with a blank key is treated as not configured. These are source-system
 * simulator keys, not end-user credentials, so they are compared in constant time and
 * never logged.
 */
@ConfigurationProperties(prefix = "nexus.security")
public class ApiKeyProperties {

    private final ApiKeys apiKeys = new ApiKeys();

    public ApiKeys getApiKeys() {
        return this.apiKeys;
    }

    /**
     * Return the role whose configured key equals the presented key, if any. Every
     * configured key is compared, so the lookup time does not reveal which role matched.
     */
    public Optional<ApiKeyRole> roleFor(String presentedKey) {
        if (!StringUtils.hasText(presentedKey)) {
            return Optional.empty();
        }
        byte[] presented = presentedKey.getBytes(StandardCharsets.UTF_8);
        ApiKeyRole match = null;
        for (ApiKeyRole role : ApiKeyRole.values()) {
            String configured = keyFor(role);
            if (StringUtils.hasText(configured)
                    && MessageDigest.isEqual(configured.getBytes(StandardCharsets.UTF_8), presented)) {
                match = role;
            }
        }
        return Optional.ofNullable(match);
    }

    public String keyFor(ApiKeyRole role) {
        return switch (role) {
            case SIMULATOR -> this.apiKeys.getSimulator();
            case EXTRACTOR -> this.apiKeys.getExtractor();
            case ADMIN -> this.apiKeys.getAdmin();
            case ANALYST -> this.apiKeys.getAnalyst();
            case SUPPORT_AGENT -> this.apiKeys.getSupportAgent();
        };
    }

    public static class ApiKeys {

        private String simulator;

        private String extractor;

        private String admin;

        private String analyst;

        private String supportAgent;

        public String getSimulator() {
            return this.simulator;
        }

        public void setSimulator(String simulator) {
            this.simulator = simulator;
        }

        public String getExtractor() {
            return this.extractor;
        }

        public void setExtractor(String extractor) {
            this.extractor = extractor;
        }

        public String getAdmin() {
            return this.admin;
        }

        public void setAdmin(String admin) {
            this.admin = admin;
        }

        public String getAnalyst() {
            return this.analyst;
        }

        public void setAnalyst(String analyst) {
            this.analyst = analyst;
        }

        public String getSupportAgent() {
            return this.supportAgent;
        }

        public void setSupportAgent(String supportAgent) {
            this.supportAgent = supportAgent;
        }
    }
}
