package com.nexus.datalake.dataapi.service;

import java.util.List;

import com.nexus.datalake.common.security.ApiKeyRole;
import com.nexus.datalake.dataapi.cache.GoldCache;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;
import com.nexus.datalake.dataapi.error.DataApiException;
import com.nexus.datalake.dataapi.error.UnavailableException;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldRepository.Customer360Row;
import com.nexus.datalake.dataapi.repository.PiiRepository;
import com.nexus.datalake.dataapi.view.CustomerView;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

/**
 * Q1: one row of {@code gold.customer_360}, masked as Gold stores it. A {@code support_agent}
 * also gets the unmasked email, read from Silver through the separate PII path and never
 * cached (spec §7.6). Every Customer 360 read is written to the audit log
 * ({@code com.nexus.datalake.dataapi.audit}), with the role and whether the email was shown.
 */
@Service
public class CustomerService {

    public static final String ENDPOINT = "/v1/customers/{id}/360";

    public static final String DATASET = "customer_360";

    public static final String AUDIT_LOGGER = "com.nexus.datalake.dataapi.audit";

    private static final Logger audit = LoggerFactory.getLogger(AUDIT_LOGGER);

    record Loaded(Customer360Row row, Freshness freshness) {
    }

    private final GoldRepository gold;

    private final PiiRepository pii;

    private final GoldSupport support;

    private final GoldCache cache;

    public CustomerService(GoldRepository gold, PiiRepository pii, GoldSupport support, GoldCache cache) {
        this.gold = gold;
        this.pii = pii;
        this.support = support;
        this.cache = cache;
    }

    public CustomerView customer360(long customerId, ApiKeyRole role) {
        boolean unmasked = role == ApiKeyRole.SUPPORT_AGENT;
        GoldCache.Served<Loaded> served;
        try {
            served = this.cache.get(ENDPOINT, List.of(DATASET), "360|" + customerId,
                    () -> new Loaded(this.gold.customer360(customerId).orElseThrow(() -> DataApiException
                            .notFound("CUSTOMER_NOT_FOUND", "No customer " + customerId + " in Customer 360.")),
                            GoldSupport.freshness(this.support.snapshot(DATASET))));
        }
        catch (RuntimeException exception) {
            log(role, customerId, false, outcome(exception));
            throw exception;
        }
        String email = null;
        if (unmasked) {
            try {
                email = this.pii.email(customerId).orElse(null);
            }
            catch (DataAccessException exception) {
                log(role, customerId, false, "UNAVAILABLE");
                throw new UnavailableException("The query engine", exception);
            }
        }
        log(role, customerId, unmasked, "OK");
        Customer360Row row = served.value().row();
        Freshness freshness = this.support.assess(served.value().freshness(), served.fromFallback());
        return new CustomerView(freshness, row.customerId(), row.fullName(), row.emailMasked(), email,
                row.countryCode(), row.region(), row.activePolicyCount(), Money.of(row.totalAnnualPremium()),
                Money.of(row.lifetimePaid()), Money.of(row.outstandingAmount()), Money.of(row.overdueAmount()),
                row.claimCount(), Money.of(row.totalClaimed()), row.lastPaymentAt(), row.activeCustomer());
    }

    private static String outcome(RuntimeException exception) {
        return exception instanceof DataApiException failure ? failure.getCode() : "ERROR";
    }

    private static void log(ApiKeyRole role, long customerId, boolean unmasked, @Nullable String outcome) {
        audit.atInfo()
                .addKeyValue("event", "customer_360_read")
                .addKeyValue("role", role.value())
                .addKeyValue("customerId", customerId)
                .addKeyValue("emailUnmasked", unmasked)
                .addKeyValue("outcome", outcome)
                .log("Customer 360 read: customer {} by {} (email unmasked: {}, outcome: {})", customerId,
                        role.value(), unmasked, outcome);
    }
}
