package com.shoplab.retrieval.support;

import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.boot.r2dbc.autoconfigure.R2dbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Import;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Base of the integration tests of the R2DBC adapters (LAB-135): the application reads and writes over R2DBC and
 * migrates the schema over JDBC, both wired to the one PostgreSQL of the test JVM through {@code @ServiceConnection}.
 *
 * <p>The container is a static field, not a bean, so closing a context never stops it. Tests that need other URLs (an
 * empty or an unreachable database, or the production wiring without {@code @ServiceConnection}) do not extend it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@PostgresTest
@Import(TestDatabaseConfiguration.class)
public abstract class ReactivePersistenceIntegrationTestBase {

    @ServiceConnection(type = {R2dbcConnectionDetails.class, JdbcConnectionDetails.class})
    static final PostgreSQLContainer POSTGRES = SharedPostgres.instance();
}
