package com.nexus.datalake.dataapi.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;

import org.jspecify.annotations.Nullable;

/**
 * A USD amount as the contract sends it: a decimal string with two places, so no cent is lost
 * in a float (contract {@code Money}). A null amount is unknown, not zero.
 */
public record Money(@Nullable String amount, String currency) {

    public static final String USD = "USD";

    public static Money of(@Nullable BigDecimal value) {
        return new Money(value == null ? null : value.setScale(2, RoundingMode.HALF_UP).toPlainString(), USD);
    }
}
