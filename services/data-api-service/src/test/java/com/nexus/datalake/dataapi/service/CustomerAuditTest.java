package com.nexus.datalake.dataapi.service;

import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.nexus.datalake.common.security.ApiKeyRole;
import com.nexus.datalake.dataapi.cache.GoldCache;
import com.nexus.datalake.dataapi.domain.FreshnessPolicy;
import com.nexus.datalake.dataapi.error.DataApiException;
import com.nexus.datalake.dataapi.error.UnavailableException;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.MetaRepository;
import com.nexus.datalake.dataapi.repository.PiiRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.event.KeyValuePair;

import org.springframework.dao.QueryTimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Every Customer 360 read is in the audit log, masked or not, served or refused (spec §7.6, §13):
 * one event on {@code com.nexus.datalake.dataapi.audit} per read, with the role, the customer and
 * whether the email was shown.
 */
class CustomerAuditTest {

    final GoldRepository gold = mock(GoldRepository.class);

    final MetaRepository meta = mock(MetaRepository.class);

    final PiiRepository pii = mock(PiiRepository.class);

    final ListAppender<ILoggingEvent> events = new ListAppender<>();

    final Logger audit = (Logger) LoggerFactory.getLogger(CustomerService.AUDIT_LOGGER);

    CustomerService service;

    @BeforeEach
    void setUp() {
        Clock clock = Clock.fixed(GoldServicesTest.NOW, ZoneOffset.UTC);
        GoldSupport support = new GoldSupport(this.gold, this.meta, new FreshnessPolicy(Duration.ofHours(48)), clock);
        this.service = new CustomerService(this.gold, this.pii, support, new GoldCache(Duration.ofHours(24), 100));
        when(this.gold.snapshot(CustomerService.DATASET))
                .thenReturn(Optional.of(GoldServicesTest.snapshot(CustomerService.DATASET, GoldServicesTest.PUBLISHED)));
        when(this.gold.customer360(7)).thenReturn(Optional.of(GoldServicesTest.customer(7)));
        when(this.gold.customer360(8)).thenReturn(Optional.empty());
        when(this.pii.email(7)).thenReturn(Optional.of("ada@example.com"));
        this.events.start();
        this.audit.addAppender(this.events);
    }

    @AfterEach
    void tearDown() {
        this.audit.detachAppender(this.events);
    }

    Map<String, String> fields(ILoggingEvent event) {
        List<KeyValuePair> pairs = event.getKeyValuePairs();
        return pairs.stream().collect(Collectors.toMap(pair -> pair.key, pair -> String.valueOf(pair.value)));
    }

    @Test
    void everyReadIsLoggedOnceWithTheRoleTheCustomerAndWhetherTheEmailWasShown() {
        this.service.customer360(7, ApiKeyRole.ANALYST);
        this.service.customer360(7, ApiKeyRole.ANALYST); // from the cache: still a read, still logged
        this.service.customer360(7, ApiKeyRole.SUPPORT_AGENT);

        assertThat(this.events.list).hasSize(3);
        assertThat(this.events.list).map(this::fields).containsExactly(
                Map.of("event", "customer_360_read", "role", "analyst", "customerId", "7", "emailUnmasked", "false",
                        "outcome", "OK"),
                Map.of("event", "customer_360_read", "role", "analyst", "customerId", "7", "emailUnmasked", "false",
                        "outcome", "OK"),
                Map.of("event", "customer_360_read", "role", "support_agent", "customerId", "7", "emailUnmasked",
                        "true", "outcome", "OK"));
        assertThat(this.events.list).allSatisfy(event -> assertThat(event.getFormattedMessage())
                .startsWith("Customer 360 read: customer 7 by "));
    }

    @Test
    void aRefusedReadIsLoggedWithItsOutcomeAndNoEmailShown() {
        assertThatThrownBy(() -> this.service.customer360(8, ApiKeyRole.SUPPORT_AGENT))
                .isInstanceOf(DataApiException.class);
        when(this.pii.email(7)).thenThrow(new QueryTimeoutException("Trino is down"));
        assertThatThrownBy(() -> this.service.customer360(7, ApiKeyRole.SUPPORT_AGENT))
                .isInstanceOf(UnavailableException.class);

        assertThat(this.events.list).map(this::fields).containsExactly(
                Map.of("event", "customer_360_read", "role", "support_agent", "customerId", "8", "emailUnmasked",
                        "false", "outcome", "CUSTOMER_NOT_FOUND"),
                Map.of("event", "customer_360_read", "role", "support_agent", "customerId", "7", "emailUnmasked",
                        "false", "outcome", "UNAVAILABLE"));
    }

    @Test
    void theAuditLogNeverCarriesTheEmailItself() {
        this.service.customer360(7, ApiKeyRole.ANALYST);
        this.service.customer360(7, ApiKeyRole.SUPPORT_AGENT);

        assertThat(this.events.list).allSatisfy(event -> {
            assertThat(event.getFormattedMessage()).doesNotContain("ada@example.com");
            assertThat(fields(event).values()).doesNotContain("ada@example.com");
        });
    }
}
