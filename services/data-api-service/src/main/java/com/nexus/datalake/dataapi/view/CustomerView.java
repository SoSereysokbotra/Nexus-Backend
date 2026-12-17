package com.nexus.datalake.dataapi.view;

import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;

import org.jspecify.annotations.Nullable;

/**
 * Contract {@code Customer360} (Q1). {@code email} is the unmasked address, sent only to a
 * {@code support_agent} key (spec §7.6); for every other key the field is left out.
 */
public record CustomerView(Freshness freshness, long customerId, String fullName, @Nullable String emailMasked,
        @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable String email, String countryCode, @Nullable String region,
        long activePolicyCount, Money totalAnnualPremium, Money lifetimePaid, Money outstandingAmount,
        Money overdueAmount, long claimCount, Money totalClaimed, @Nullable Instant lastPaymentAt,
        @JsonProperty("isActiveCustomer") boolean isActiveCustomer) {
}
