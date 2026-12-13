package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;

import com.shoplab.retrieval.support.SharedPostgres;
import io.r2dbc.postgresql.api.PostgresqlConnection;
import io.r2dbc.postgresql.codec.Vector;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Wrapped;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.testcontainers.postgresql.PostgreSQLContainer;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * What the ADR of LAB-133 states about R2DBC with pgvector, checked one behaviour at a time against a throwaway
 * PostgreSQL. Each test asserts what was observed, so it documents it.
 */
class R2dbcPgvectorChecksTests {

    private static final int DIMENSIONS = 1024;
    private static final Duration WAIT = Duration.ofSeconds(30);
    private static final String SETTINGS =
            "SELECT current_setting('hnsw.ef_search') || ' ' || current_setting('hnsw.iterative_scan') AS value";
    private static final String SET_EF_SEARCH = "SET LOCAL hnsw.ef_search = 123";
    private static final String SET_ITERATIVE_SCAN = "SET LOCAL hnsw.iterative_scan = relaxed_order";

    private PocConnections.Target target;
    private PocConnections connections;

    @BeforeEach
    void createDatabaseWithTheExtension() {
        target = newDatabase();
        try (PocConnections setup = PocConnections.open(target, Map.of(), 1)) {
            setup.jdbc().execute("CREATE EXTENSION vector");
            setup.jdbc().execute("CREATE TABLE poc_vector (id int PRIMARY KEY, embedding vector(1024))");
        }
        // A single connection: whatever a test leaves in the session is seen by the next statement.
        connections = PocConnections.open(target, Map.of(), 1);
    }

    @AfterEach
    void close() {
        connections.close();
    }

    @Test
    void theDriverCodecWritesAndReadsAVectorExactly() {
        float[] written = vector();

        connections.client().sql("INSERT INTO poc_vector (id, embedding) VALUES (1, $1)")
                .bind(0, written).then().block(WAIT);

        assertThat(readWithCodec(1)).containsExactly(written);
    }

    @Test
    void theTextLiteralWritesTheSameValuesAsTheCodec() {
        float[] written = vector();

        connections.client().sql("INSERT INTO poc_vector (id, embedding) VALUES (2, CAST($1 AS public.vector))")
                .bind(0, VectorLiteral.of(written)).then().block(WAIT);

        assertThat(readWithCodec(2)).containsExactly(written);
        String text = connections.client().sql("SELECT CAST(embedding AS text) FROM poc_vector WHERE id = 2")
                .map(row -> row.get(0, String.class)).one().block(WAIT);
        String[] values = text.substring(1, text.length() - 1).split(",");
        for (int index = 0; index < DIMENSIONS; index++) {
            assertThat(Float.parseFloat(values[index])).isEqualTo(written[index]);
        }
    }

    @Test
    void aNullVectorIsBoundWithTheDriverVectorType() {
        connections.client().sql("INSERT INTO poc_vector (id, embedding) VALUES (3, $1)")
                .bindNull(0, Vector.class).then().block(WAIT);

        Boolean isNull = connections.client().sql("SELECT embedding IS NULL FROM poc_vector WHERE id = 3")
                .map(row -> row.get(0, Boolean.class)).one().block(WAIT);

        assertThat(isNull).isTrue();
    }

    @Test
    void aVectorWithTheWrongSizeIsRejectedByTheDatabase() {
        Mono<Void> insert = connections.client().sql("INSERT INTO poc_vector (id, embedding) VALUES (4, $1)")
                .bind(0, new float[DIMENSIONS - 1]).then();

        assertThatThrownBy(() -> insert.block(WAIT)).hasStackTraceContaining("expected 1024 dimensions");
    }

    @Test
    void theCodecIsMissingOnAConnectionOpenedBeforeTheExtensionExisted() {
        PocConnections.Target empty = newDatabase();
        try (PocConnections early = PocConnections.open(empty, Map.of(), 1)) {
            early.client().sql("SELECT 1").then().block(WAIT);
            early.jdbc().execute("CREATE EXTENSION vector");

            Mono<String> withOldConnection = echo(early, new float[] {1.0f, 2.0f});

            assertThatThrownBy(() -> withOldConnection.block(WAIT))
                    .hasStackTraceContaining("Cannot encode parameter");
        }
        try (PocConnections late = PocConnections.open(empty, Map.of(), 1)) {
            assertThat(echo(late, new float[] {1.0f, 2.0f}).block(WAIT)).isEqualTo("[1,2]");
        }
    }

    @Test
    void indexSettingsApplyInsideTheTransactionOnly() {
        loadVectorLibrary();

        String inside = settingsAfter(SET_EF_SEARCH, SET_ITERATIVE_SCAN)
                .then(currentSettings())
                .as(connections.transaction()::transactional)
                .block(WAIT);

        assertThat(inside).isEqualTo("123 relaxed_order");
        assertThat(currentSettings().block(WAIT)).isEqualTo("40 off");
    }

    @Test
    void indexSettingsDoNotStayAfterAFailedTransaction() {
        loadVectorLibrary();

        Mono<Void> failing = settingsAfter(SET_EF_SEARCH, SET_ITERATIVE_SCAN)
                .then(connections.client().sql("SELECT 1 / 0").then())
                .as(connections.transaction()::transactional);

        assertThatThrownBy(() -> failing.block(WAIT)).hasStackTraceContaining("division by zero");
        assertThat(currentSettings().block(WAIT)).isEqualTo("40 off");
    }

    @Test
    void indexSettingsDoNotStayAfterACancelledTransaction() {
        loadVectorLibrary();

        Mono<Void> slow = settingsAfter(SET_EF_SEARCH, SET_ITERATIVE_SCAN)
                .then(connections.client().sql("SELECT pg_sleep(2)").then())
                .as(connections.transaction()::transactional);

        assertThatThrownBy(() -> slow.timeout(Duration.ofMillis(500)).block(WAIT))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(currentSettings().block(WAIT)).isEqualTo("40 off");
    }

    @Test
    void cancellingTheSubscriptionDoesNotStopTheStatement() {
        Disposable running = connections.client().sql("SELECT pg_sleep(4) /* poc-cancel-only */").then().subscribe();
        await().atMost(WAIT).until(() -> isActive("poc-cancel-only"));

        running.dispose();

        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(2))
                .until(() -> isActive("poc-cancel-only"));
    }

    @Test
    void aCancelRequestSentOnCancelStopsTheStatement() {
        Disposable running = connections.client().inConnection(connection -> {
            PostgresqlConnection postgres = postgresConnection(connection);
            return Flux.from(connection.createStatement("SELECT pg_sleep(20) /* poc-cancel-request */").execute())
                    .flatMap(result -> result.map((row, metadata) -> 1))
                    .doOnCancel(() -> postgres.cancelRequest().subscribe())
                    .then();
        }).subscribe();
        await().atMost(WAIT).until(() -> isActive("poc-cancel-request"));

        running.dispose();

        await().atMost(Duration.ofSeconds(3)).until(() -> !isActive("poc-cancel-request"));
    }

    @Test
    void aStatementTimeoutStopsTheStatementInTheDatabase() {
        Mono<Void> slow = connections.client().sql("SET LOCAL statement_timeout = 500").then()
                .then(connections.client().sql("SELECT pg_sleep(20) /* poc-statement-timeout */").then())
                .as(connections.transaction()::transactional);

        assertThatThrownBy(() -> slow.block(WAIT)).hasStackTraceContaining("statement timeout");
        assertThat(isActive("poc-statement-timeout")).isFalse();
    }

    @Test
    void springBootStopsCreatingTheJdbcDataSourceWhenThereIsAConnectionFactory() {
        ApplicationContextRunner jdbcOnly = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DataSourceAutoConfiguration.class))
                .withPropertyValues("spring.datasource.url=jdbc:postgresql://localhost:5432/none");

        jdbcOnly.run(context -> assertThat(context).hasSingleBean(DataSource.class));
        jdbcOnly.withBean(ConnectionFactory.class, () -> mock(ConnectionFactory.class))
                .run(context -> assertThat(context).doesNotHaveBean(DataSource.class));
    }

    private static PocConnections.Target newDatabase() {
        PostgreSQLContainer postgres = SharedPostgres.instance();
        String name = "poc_" + UUID.randomUUID().toString().replace("-", "");
        PocConnections.Target server = new PocConnections.Target(postgres.getHost(), postgres.getMappedPort(5432),
                postgres.getDatabaseName(), postgres.getUsername(), postgres.getPassword());
        try (PocConnections admin = PocConnections.open(server, Map.of(), 1)) {
            admin.jdbc().execute("CREATE DATABASE " + name);
        }
        return new PocConnections.Target(server.host(), server.port(), name, server.user(), server.password());
    }

    private static float[] vector() {
        Random random = new Random(133);
        float[] values = new float[DIMENSIONS];
        for (int index = 0; index < DIMENSIONS; index++) {
            values[index] = random.nextFloat() * 2 - 1;
        }
        values[0] = -1.0f;
        values[1] = 1.2e-38f;
        values[2] = -0.0f;
        values[3] = 0.1f;
        return values;
    }

    private float[] readWithCodec(int id) {
        return connections.client().sql("SELECT embedding FROM poc_vector WHERE id = " + id)
                .map(row -> row.get("embedding", float[].class)).one().block(WAIT);
    }

    private static Mono<String> echo(PocConnections on, float[] value) {
        return on.client().sql("SELECT CAST($1 AS text)").bind(0, value)
                .map(row -> row.get(0, String.class)).one();
    }

    /** The extension defines its settings when it is first used in a session. */
    private void loadVectorLibrary() {
        connections.client().sql("SELECT CAST('[1]' AS public.vector)").then().block(WAIT);
    }

    private Mono<Void> settingsAfter(String... statements) {
        return Flux.fromIterable(List.of(statements))
                .concatMap(statement -> connections.client().sql(statement).then())
                .then();
    }

    private Mono<String> currentSettings() {
        return connections.client().sql(SETTINGS).map(row -> row.get("value", String.class)).one();
    }

    private boolean isActive(String marker) {
        Integer running = connections.jdbc().queryForObject("""
                SELECT count(*) FROM pg_stat_activity
                WHERE datname = current_database() AND state = 'active' AND pid <> pg_backend_pid()
                  AND query LIKE ?
                """, Integer.class, "%" + marker + "%");
        return running != null && running > 0;
    }

    private static PostgresqlConnection postgresConnection(Connection connection) {
        Object current = connection;
        while (!(current instanceof PostgresqlConnection) && current instanceof Wrapped<?> wrapped) {
            current = wrapped.unwrap();
        }
        return (PostgresqlConnection) current;
    }
}
