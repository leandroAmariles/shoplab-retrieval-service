package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.support.SharedPostgres;
import io.r2dbc.postgresql.codec.Vector;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.ContextConfiguration;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The schema is migrated, and the {@code vector} extension created, before the R2DBC pool opens its first connection
 * (specs/LAB-138, FR-002): the driver learns the type of a vector when it connects, so a pool that opened its
 * {@code initial-size} connections first would never be able to write one. The database of this test is new and has no
 * extension, and the pool is asked to open 2 connections at startup.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ContextConfiguration(initializers = FlywayBeforePoolIntegrationTests.EmptyDatabase.class)
class FlywayBeforePoolIntegrationTests {

    private static final String DATABASE = "flyway_before_pool";

    @Autowired
    private DatabaseClient databaseClient;

    private JdbcTemplate jdbc;

    /** Against the database of this test, not the shared one, and only once the context has migrated it. */
    @Autowired
    void connect(Environment environment) {
        jdbc = new JdbcTemplate(new DriverManagerDataSource(environment.getRequiredProperty("spring.datasource.url"),
                environment.getRequiredProperty("spring.datasource.username"),
                environment.getRequiredProperty("spring.datasource.password")));
    }

    @Test
    void theExtensionAndTheSchemaExistWhenThePoolOpensAndAVectorCanBeWrittenAndRead() {
        assertThat(jdbc.queryForObject("SELECT count(*) FROM pg_extension WHERE extname = 'vector'", Integer.class))
                .isEqualTo(1);
        UUID documentId = jdbc.queryForObject("""
                INSERT INTO retrieval.document (source, title) VALUES ('flyway-before-pool.md', 'T') RETURNING id
                """, UUID.class);
        UUID chunkId = jdbc.queryForObject("""
                INSERT INTO retrieval.chunk (document_id, chunk_index, content) VALUES (?, 0, 'x') RETURNING id
                """, UUID.class, documentId);
        float[] vector = new float[1024];
        vector[0] = 0.25f;
        vector[1023] = -1.5f;

        Long updated = databaseClient.sql("UPDATE retrieval.chunk SET embedding = $1, embedding_model = 'm' "
                + "WHERE id = $2")
                .bind(0, Vector.of(vector)).bind(1, chunkId).fetch().rowsUpdated().block();
        Vector read = databaseClient.sql("SELECT embedding FROM retrieval.chunk WHERE id = $1")
                .bind(0, chunkId).map(row -> row.get("embedding", Vector.class)).one().block();

        assertThat(updated).isEqualTo(1L);
        assertThat(read.getVector()).containsExactly(vector);
    }

    /** Creates a new database in the shared server, without the extension, and points the application at it. */
    static final class EmptyDatabase implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext context) {
            PostgreSQLContainer postgres = SharedPostgres.instance();
            try (Connection connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(),
                    postgres.getPassword()); Statement statement = connection.createStatement()) {
                statement.execute("DROP DATABASE IF EXISTS " + DATABASE);
                statement.execute("CREATE DATABASE " + DATABASE);
            } catch (java.sql.SQLException failure) {
                throw new IllegalStateException("Could not create the empty database of the test", failure);
            }
            String host = postgres.getHost() + ":" + postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT);
            TestPropertyValues.of(
                    "spring.datasource.url=jdbc:postgresql://" + host + "/" + DATABASE,
                    "spring.datasource.username=" + postgres.getUsername(),
                    "spring.datasource.password=" + postgres.getPassword(),
                    "spring.r2dbc.url=r2dbc:postgresql://" + host + "/" + DATABASE,
                    "spring.r2dbc.username=" + postgres.getUsername(),
                    "spring.r2dbc.password=" + postgres.getPassword(),
                    "spring.r2dbc.pool.initial-size=2",
                    "spring.r2dbc.pool.max-size=3",
                    "shoplab.retrieval.embedding.auto-index=false").applyTo(context);
        }
    }
}
