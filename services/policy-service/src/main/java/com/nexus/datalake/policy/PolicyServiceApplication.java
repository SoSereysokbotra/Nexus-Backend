package com.nexus.datalake.policy;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.security.autoconfigure.UserDetailsServiceAutoConfiguration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Policy Management System (spec §4.3, §4.7): a thin REST API that owns {@code policy_db}
 * and enforces the policy status lifecycle.
 *
 * <p>No user store: callers authenticate with API keys only (§13), so Boot's default
 * in-memory user (and its generated password in the log) is switched off.
 */
@SpringBootApplication(exclude = UserDetailsServiceAutoConfiguration.class)
@EnableScheduling
public class PolicyServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PolicyServiceApplication.class, args);
    }
}
