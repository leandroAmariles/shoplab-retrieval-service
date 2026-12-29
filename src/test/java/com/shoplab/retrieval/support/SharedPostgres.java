package com.shoplab.retrieval.support;

import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * One throwaway PostgreSQL (same image as the local compose and dev) for the whole test JVM: every application
 * context points at it, so the suite pays the container start once instead of once per context (specs/LAB-105, D-4).
 * Testcontainers' reaper removes the container when the JVM exits.
 */
public final class SharedPostgres {

    private static final DockerImageName IMAGE = DockerImageName.parse("pgvector/pgvector:0.8.7-pg16")
            .asCompatibleSubstituteFor("postgres");

    /** Each class with its own WireMock port is a new context with its own pool: LAB-114 added several (was 300). */
    private static final int MAX_CONNECTIONS = 600;

    private static PostgreSQLContainer container;

    private SharedPostgres() {
    }

    public static synchronized PostgreSQLContainer instance() {
        if (container == null) {
            container = new PostgreSQLContainer(IMAGE);
            // Every cached application context keeps its own connection pool against this one server: the default
            // limit of 100 connections runs out once the suite has enough distinct contexts.
            container.withCommand("postgres", "-c", "max_connections=" + MAX_CONNECTIONS);
            container.start();
        }
        return container;
    }

    /**
     * A private {@code JdbcTemplate} without a pool against the shared container, for the tests that seed or inspect
     * rows: in {@code r2dbc} mode the application has no {@code DataSource} (specs/LAB-139).
     */
    public static JdbcTemplate jdbcTemplate() {
        PostgreSQLContainer postgres = instance();
        return new JdbcTemplate(new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(),
                postgres.getPassword()));
    }

    /** The R2DBC URL of the shared container, for the properties and for the tests that open their own connection. */
    public static String r2dbcUrl() {
        PostgreSQLContainer postgres = instance();
        return "r2dbc:postgresql://%s:%d/%s".formatted(postgres.getHost(),
                postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT), postgres.getDatabaseName());
    }

    /**
     * Points {@code spring.datasource.*} and {@code spring.r2dbc.*} of the context under test at the shared
     * container. Every cached context keeps a Hikari pool and an R2DBC pool against it, so the R2DBC pool is capped
     * at 3 connections to stay far from {@code MAX_CONNECTIONS}.
     */
    public static class Initializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext context) {
            PostgreSQLContainer postgres = instance();
            TestPropertyValues.of(
                    "spring.datasource.url=" + postgres.getJdbcUrl(),
                    "spring.datasource.username=" + postgres.getUsername(),
                    "spring.datasource.password=" + postgres.getPassword(),
                    "spring.r2dbc.url=" + r2dbcUrl(),
                    "spring.r2dbc.username=" + postgres.getUsername(),
                    "spring.r2dbc.password=" + postgres.getPassword(),
                    "spring.r2dbc.pool.max-size=3",
                    // No test wants documents indexed behind its back by the real model (specs/LAB-21).
                    "shoplab.retrieval.embedding.auto-index=false").applyTo(context);
        }
    }
}
