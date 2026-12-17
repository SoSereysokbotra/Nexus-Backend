package com.nexus.datalake.dataapi.repository;

import java.util.Optional;

import com.nexus.datalake.dataapi.config.DataSourceConfig;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * The one personal value the Data API may read unmasked: a customer's email, from Silver, for
 * a support agent (spec §7.6). It runs as the Trino user {@code data-api-pii}, which may read
 * {@code silver.customers.customer_id} and {@code email} and nothing else. Callers log every use.
 */
@Repository
public class PiiRepository {

    private final JdbcClient trino;

    public PiiRepository(@Qualifier(DataSourceConfig.PII) JdbcClient trino) {
        this.trino = trino;
    }

    /** The email, or empty when the customer has none or is not in Silver. */
    public Optional<String> email(long customerId) {
        return this.trino.sql("SELECT email FROM lake.silver.customers WHERE customer_id = ?")
                .param(customerId)
                .query((rs, n) -> Optional.ofNullable(rs.getString(1)))
                .optional()
                .flatMap(email -> email);
    }
}
