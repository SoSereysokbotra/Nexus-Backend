package com.nexus.datalake.dataapi.config;

import javax.sql.DataSource;

import com.zaxxer.hikari.HikariDataSource;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Three read-only connections (spec §7.6, §13):
 * <ul>
 * <li>{@code platform_meta} as {@code platform_extract}: runs, DQ results, Gold publishes</li>
 * <li>Trino as {@code data-api}: Gold, the quarantine counts and the stream snapshots only
 * ({@code infrastructure/trino/rules.json})</li>
 * <li>Trino as {@code data-api-pii}: {@code silver.customers.email} only, for the audited
 * support-agent path</li>
 * </ul>
 * The service starts without Trino ({@code initializationFailTimeout = -1}) and answers
 * {@code 503} or a stale copy until it is back.
 */
@Configuration(proxyBeanMethods = false)
public class DataSourceConfig {

    public static final String META = "metaJdbc";

    public static final String GOLD = "goldJdbc";

    public static final String PII = "piiJdbc";

    @Bean
    @Primary
    DataSource metaDataSource(DataApiProperties properties) {
        DataApiProperties.Meta meta = properties.meta();
        HikariDataSource dataSource = pool("meta", meta.poolSize(), properties.trino());
        dataSource.setJdbcUrl(meta.url());
        dataSource.setUsername(meta.username());
        dataSource.setPassword(meta.password());
        dataSource.setReadOnly(true);
        return dataSource;
    }

    @Bean
    DataSource goldDataSource(DataApiProperties properties) {
        return trino("gold", properties.trino().user(), properties.trino().poolSize(), properties.trino());
    }

    @Bean
    DataSource piiDataSource(DataApiProperties properties) {
        return trino("pii", properties.trino().piiUser(), 2, properties.trino());
    }

    @Bean(META)
    JdbcClient metaJdbc(@Qualifier("metaDataSource") DataSource dataSource) {
        return JdbcClient.create(dataSource);
    }

    @Bean(GOLD)
    JdbcClient goldJdbc(@Qualifier("goldDataSource") DataSource dataSource) {
        return JdbcClient.create(dataSource);
    }

    @Bean(PII)
    JdbcClient piiJdbc(@Qualifier("piiDataSource") DataSource dataSource) {
        return JdbcClient.create(dataSource);
    }

    private static HikariDataSource trino(String name, String user, int size, DataApiProperties.Trino trino) {
        HikariDataSource dataSource = pool(name, size, trino);
        dataSource.setDriverClassName("io.trino.jdbc.TrinoDriver");
        dataSource.setJdbcUrl(trino.url());
        // Trino has no login in this setup: the user name selects the access rules.
        dataSource.setUsername(user);
        // The driver's HTTP timeout: Trino's protocol answers each call within a second, a long
        // query included, so only a Trino that is gone reaches it.
        dataSource.addDataSourceProperty("timeout", trino.requestTimeout().toMillis() + "ms");
        return dataSource;
    }

    private static HikariDataSource pool(String name, int size, DataApiProperties.Trino trino) {
        HikariDataSource dataSource = new HikariDataSource();
        dataSource.setPoolName("data-api-" + name);
        dataSource.setMaximumPoolSize(size);
        dataSource.setMinimumIdle(0);
        dataSource.setConnectionTimeout(trino.connectionTimeout().toMillis());
        dataSource.setInitializationFailTimeout(-1);
        return dataSource;
    }
}
