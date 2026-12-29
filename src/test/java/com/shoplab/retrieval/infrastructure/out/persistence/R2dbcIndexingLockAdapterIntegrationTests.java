package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import com.shoplab.retrieval.RetrievalServiceApplication;
import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.application.usecase.DocumentEmbedder;
import com.shoplab.retrieval.config.EmbeddingProperties;
import com.shoplab.retrieval.domain.model.IndexingSummary;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.domain.model.enums.IndexScope;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.core.DatabaseClient;
import org.testcontainers.postgresql.PostgreSQLContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

/**
 * One run at a time across instances, with a lease that expires and is freed on an orderly shutdown (specs/LAB-138,
 * US3; ADR-0033): all times come from the database clock.
 */
class R2dbcIndexingLockAdapterIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final String CLOSING_LOCK = "r2lock-closing-test";
    private static final String SOURCE = "test/r2lock-embed.md";

    @Autowired
    private DatabaseClient databaseClient;

    @Autowired
    private R2dbcEmbeddingStoreAdapter store;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    @AfterEach
    void freeTheLockAndTheDocuments() {
        jdbc.update("DELETE FROM retrieval.indexing_lock");
        jdbc.update("DELETE FROM retrieval.document WHERE source = ?", SOURCE);
    }

    private R2dbcIndexingLockAdapter instance(Duration lease) {
        return new R2dbcIndexingLockAdapter(databaseClient, lease);
    }

    private int rowsOf(String name) {
        return jdbc.queryForObject("SELECT count(*) FROM retrieval.indexing_lock WHERE name = ?", Integer.class,
                name);
    }

    private double secondsLeft() {
        return jdbc.queryForObject(
                "SELECT extract(epoch FROM locked_until - now()) FROM retrieval.indexing_lock", Double.class);
    }

    @Test
    void onlyOneRunTakesItAtATime() {
        var first = instance(Duration.ofSeconds(90));
        var second = instance(Duration.ofSeconds(90));

        String owner = first.tryAcquire().block(TIMEOUT);

        assertThat(owner).isNotBlank();
        assertThat(second.tryAcquire().blockOptional(TIMEOUT)).isEmpty();
        assertThat(first.tryAcquire().blockOptional(TIMEOUT)).as("not even the same instance").isEmpty();
        assertThat(secondsLeft()).isBetween(80.0, 90.0);
        StepVerifier.create(first.isHeld("embeddings")).expectNext(true).expectComplete().verify(TIMEOUT);
        StepVerifier.create(first.isHeld("another-name")).expectNext(false).expectComplete().verify(TIMEOUT);
    }

    @Test
    void namedTurnsAreIndependent() {
        var lock = instance(Duration.ofSeconds(90));

        assertThat(lock.tryAcquire("catalog_sync").block(TIMEOUT)).isNotBlank();
        assertThat(lock.tryAcquire("embeddings").block(TIMEOUT)).isNotBlank();
        assertThat(lock.tryAcquire("catalog_sync").blockOptional(TIMEOUT)).isEmpty();
    }

    @Test
    void onlyItsOwnerRenewsAndReleasesIt() {
        var lock = instance(Duration.ofSeconds(90));
        String owner = lock.tryAcquire().block(TIMEOUT);

        assertThat(lock.renew("someone-else").block(TIMEOUT)).isFalse();
        lock.release("someone-else").block(TIMEOUT);
        assertThat(lock.tryAcquire().blockOptional(TIMEOUT)).isEmpty();

        assertThat(lock.renew(owner).block(TIMEOUT)).isTrue();
        lock.release(owner).block(TIMEOUT);
        assertThat(lock.tryAcquire().blockOptional(TIMEOUT)).isPresent();
    }

    @Test
    void renewingExtendsTheLeaseByTheDatabaseClock() {
        var lock = instance(Duration.ofSeconds(90));
        String owner = lock.tryAcquire().block(TIMEOUT);
        jdbc.update("UPDATE retrieval.indexing_lock SET locked_until = now() + interval '5 seconds'");

        assertThat(lock.renew(owner).block(TIMEOUT)).isTrue();

        assertThat(secondsLeft()).isBetween(80.0, 90.0);
    }

    @Test
    void anExpiredLeaseCanBeTakenAndItsFormerOwnerLosesIt() throws InterruptedException {
        var dead = instance(Duration.ofMillis(200));
        var alive = instance(Duration.ofSeconds(90));
        String former = dead.tryAcquire().block(TIMEOUT);
        assertThat(dead.isHeld("embeddings").block(TIMEOUT)).isTrue();

        Thread.sleep(400);

        assertThat(dead.isHeld("embeddings").block(TIMEOUT)).isFalse();
        assertThat(alive.tryAcquire().blockOptional(TIMEOUT)).isPresent();
        assertThat(dead.renew(former).block(TIMEOUT)).isFalse();
    }

    @Test
    void anUnreachableDatabaseIsATechnicalFailure() {
        var broken = new R2dbcIndexingLockAdapter(DatabaseClient.create(io.r2dbc.spi.ConnectionFactories.get(
                "r2dbc:postgresql://nobody:nothing@127.0.0.1:1/none?connectTimeout=PT1S")));

        StepVerifier.create(broken.tryAcquire())
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(com.shoplab.retrieval.shared.exception.HelpdeskException.class))
                .verify(TIMEOUT);
    }

    @Test
    void closingARealContextFreesWhatItHoldsWithoutBlocking() {
        PostgreSQLContainer postgres = SharedPostgres.instance();
        String port = ":" + postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT) + "/";
        // Before starting anything: both URLs must point at the port of this container, never at the 5432 of the
        // developer's machine, because the context runs Flyway and may index as soon as it starts.
        assertThat(postgres.getJdbcUrl()).contains(port);
        assertThat(SharedPostgres.r2dbcUrl()).contains(port);
        // Command-line arguments, not default properties: application.yml and the environment would override those
        // and the context would reach for the database of the developer's machine instead of this container.
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(RetrievalServiceApplication.class)
                .web(WebApplicationType.NONE)
                .run("--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--spring.r2dbc.url=" + SharedPostgres.r2dbcUrl(),
                        "--spring.r2dbc.username=" + postgres.getUsername(),
                        "--spring.r2dbc.password=" + postgres.getPassword(),
                        "--spring.r2dbc.pool.max-size=3",
                        "--shoplab.retrieval.embedding.auto-index=false",
                        "--spring.main.banner-mode=off")) {
            assertThat(context.getBean(HikariDataSource.class).getJdbcUrl()).contains(port);
            assertThat(context.getEnvironment().getProperty("spring.r2dbc.url")).contains(port);
            assertThat(context.getBean(DatabaseClient.class).sql("SELECT current_database() AS name").map(row -> row
                    .get("name", String.class)).one().block(TIMEOUT)).isEqualTo(postgres.getDatabaseName());
            R2dbcIndexingLockAdapter lock = context.getBean(R2dbcIndexingLockAdapter.class);
            assertThat(lock.isRunning()).isTrue();
            assertThat(lock.tryAcquire(CLOSING_LOCK).block(TIMEOUT)).isNotBlank();
            assertThat(rowsOf(CLOSING_LOCK)).isEqualTo(1);

            context.close();

            assertThat(lock.isRunning()).isFalse();
            assertThat(rowsOf(CLOSING_LOCK)).isZero();
        }
    }

    @Test
    void twoSubscribersRacingOnDifferentThreadsAcquireExactlyOnce() {
        var lock = instance(Duration.ofSeconds(90));
        AtomicInteger barrier = new AtomicInteger();

        List<String> owners = Flux.range(0, 2)
                .flatMap(index -> Mono.defer(() -> {
                    awaitTogether(barrier);
                    return lock.tryAcquire();
                }).subscribeOn(Schedulers.parallel()))
                .collectList().block(TIMEOUT);

        assertThat(owners).hasSize(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.indexing_lock", Integer.class)).isEqualTo(1);
    }

    @Test
    void twoIndexingRunsAtTheSameTimeNeverIndexTogether() {
        UUID document = jdbc.queryForObject(
                "INSERT INTO retrieval.document (source, title) VALUES (?, 'Prueba') RETURNING id", UUID.class, SOURCE);
        for (int index = 0; index < 3; index++) {
            jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content) VALUES (?, ?, ?)", document,
                    index, "fragmento " + index);
        }
        AtomicInteger running = new AtomicInteger();
        AtomicInteger maxConcurrent = new AtomicInteger();
        AtomicInteger batches = new AtomicInteger();
        DeterministicEmbeddingPort deterministic = new DeterministicEmbeddingPort("bge-m3");
        EmbeddingPort slowModel = new EmbeddingPort() {
            @Override
            public Mono<List<float[]>> embed(List<String> texts, EmbeddingPurpose purpose) {
                return Mono.defer(() -> {
                    maxConcurrent.accumulateAndGet(running.incrementAndGet(), Math::max);
                    batches.incrementAndGet();
                    return Mono.delay(Duration.ofMillis(400)).then(deterministic.embed(texts, purpose));
                }).doFinally(signal -> running.decrementAndGet());
            }

            @Override
            public String modelName() {
                return "bge-m3";
            }
        };
        R2dbcIndexingLockAdapter firstLock = spy(instance(Duration.ofSeconds(90)));
        R2dbcIndexingLockAdapter secondLock = spy(instance(Duration.ofSeconds(90)));
        EmbeddingProperties oneChunkAtATime = new EmbeddingProperties(1, 5, false, "false");
        DocumentEmbedder first = new DocumentEmbedder(store, slowModel, mock(EmbeddingMetricsPort.class), firstLock,
                oneChunkAtATime);
        DocumentEmbedder second = new DocumentEmbedder(store, slowModel, mock(EmbeddingMetricsPort.class),
                secondLock, oneChunkAtATime);
        AtomicInteger barrier = new AtomicInteger();

        List<IndexingSummary> summaries = Flux.just(first, second)
                .flatMap(embedder -> Mono.defer(() -> {
                    awaitTogether(barrier);
                    return embedder.run(IndexScope.PENDING);
                }).subscribeOn(Schedulers.parallel()))
                .collectList().block(Duration.ofSeconds(60));

        assertThat(maxConcurrent.get()).isEqualTo(1);
        assertThat(summaries).filteredOn(IndexingSummary::skipped).hasSize(1);
        assertThat(summaries).filteredOn(summary -> !summary.skipped()).singleElement()
                .satisfies(summary -> assertThat(summary.documents()).isEqualTo(1));
        assertThat(batches.get()).as("the document is computed once, in 3 batches").isEqualTo(3);
        int renewals = mockitoRenewals(firstLock) + mockitoRenewals(secondLock);
        assertThat(renewals).as("the lease is renewed before each batch").isGreaterThanOrEqualTo(3);
        assertThat(jdbc.queryForObject("SELECT index_status FROM retrieval.document WHERE source = ?", String.class,
                SOURCE)).isEqualTo("INDEXED");
    }

    private static int mockitoRenewals(R2dbcIndexingLockAdapter lock) {
        return (int) org.mockito.Mockito.mockingDetails(lock).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals("renew")
                        && invocation.getMethod().getParameterCount() == 2)
                .count();
    }

    /** Both subscribers wait for each other without parking the thread, which BlockHound would reject. */
    private static void awaitTogether(AtomicInteger arrived) {
        arrived.incrementAndGet();
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (arrived.get() < 2) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("The two subscribers did not meet");
            }
        }
    }
}
