package com.shoplab.retrieval.infrastructure.out.persistence;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.MODEL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.application.port.out.ProductVectorSearchPort;
import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.config.RetrievalSearchProperties;
import com.shoplab.retrieval.support.HybridCorpusFixtures;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.postgresql.api.PostgresqlConnection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Wrapped;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

/**
 * A cancelled search stops in PostgreSQL and leaves the pool clean (specs/LAB-139, US2). A lock on the table keeps the
 * statement running, so what {@code pg_stat_activity} shows is deterministic; the lock stays while the statement has to
 * disappear. The branch timeout is far above the time of the test, so only the cancellation can stop it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "shoplab.retrieval.hybrid.branch-timeout=60s",
        "shoplab.retrieval.embedding.auto-index=false"})
class R2dbcSearchCancellationIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Duration CANCELLED_WITHIN = Duration.ofSeconds(2);

    @RegisterExtension
    static WireMockExtension gateway = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort().gzipDisabled(true)).build();

    @DynamicPropertySource
    static void gatewayUrl(DynamicPropertyRegistry registry) {
        registry.add("spring.ai.openai.base-url", () -> gateway.baseUrl() + "/v1");
    }

    @Autowired
    private ConnectionFactory connectionFactory;

    @Autowired
    private KnowledgeVectorSearchPort knowledge;

    @Autowired
    private ProductVectorSearchPort products;

    @Autowired
    private LexicalSearchPort lexical;

    @Autowired
    private DatabaseClient databaseClient;

    @Value("${local.server.port}")
    private int port;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @BeforeEach
    void seed() {
        HybridCorpusFixtures.seed(jdbc);
    }

    @AfterEach
    void clean() {
        HybridCorpusFixtures.clean(jdbc);
    }

    private int acquired() {
        Object current = connectionFactory;
        while (!(current instanceof ConnectionPool)) {
            current = ((Wrapped<?>) current).unwrap();
        }
        return ((ConnectionPool) current).getMetrics().orElseThrow().acquiredSize();
    }

    @Test
    void theDriverConnectionIsReachableBehindThePoolAndTheProxy() {
        io.r2dbc.spi.Connection connection = Mono.from(connectionFactory.create()).block(TIMEOUT);
        try {
            assertThat(connection).isNotInstanceOf(PostgresqlConnection.class);
            assertThat(R2dbcCancellableSearch.unwrap(connection)).isNotNull();
        } finally {
            Mono.from(connection.close()).block(TIMEOUT);
        }
    }

    @Test
    void cancellingAVectorSearchStopsItInPostgres() {
        assertCancelled("retrieval.chunk", knowledge.search(HybridCorpusFixtures.queryVector(), MODEL, 3));
    }

    @Test
    void cancellingAProductSearchStopsItInPostgres() {
        assertCancelled("retrieval.chunk",
                products.searchProducts(HybridCorpusFixtures.queryVector(), MODEL, 3));
    }

    @Test
    void cancellingALexicalSearchStopsItInPostgres() {
        assertCancelled("retrieval.chunk_lexical",
                lexical.searchKnowledge("boleto", MODEL, HybridCorpusFixtures.queryVector(), 20, null));
    }

    private void assertCancelled(String table, Mono<?> search) {
        try (R2dbcSearchTestSupport.TableLock lock = new R2dbcSearchTestSupport.TableLock(table)) {
            Disposable running = search.subscribe();
            await().atMost(TIMEOUT).until(() -> R2dbcSearchTestSupport.searchesWaitingForALock() == 1);

            running.dispose();

            await().atMost(CANCELLED_WITHIN).pollInterval(Duration.ofMillis(20))
                    .until(() -> R2dbcSearchTestSupport.searchesWaitingForALock() == 0);
            await().atMost(CANCELLED_WITHIN).until(() -> acquired() == 0);
        }
    }

    @Test
    void theNextStatementsOfASmallPoolAreNeverCancelled() {
        ConnectionPool pool = R2dbcSearchTestSupport.pool(1);
        RetrievalHybridProperties hybrid = R2dbcSearchTestSupport.branchTimeout(Duration.ofSeconds(60));
        R2dbcLexicalSearchAdapter blocked = new R2dbcLexicalSearchAdapter(pool, hybrid);
        R2dbcProductVectorSearchAdapter next = new R2dbcProductVectorSearchAdapter(pool,
                new RetrievalSearchProperties(null), hybrid);
        float[] query = HybridCorpusFixtures.queryVector();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        try {
            try (R2dbcSearchTestSupport.TableLock lock =
                    new R2dbcSearchTestSupport.TableLock("retrieval.chunk_lexical")) {
                for (int cycle = 0; cycle < 50; cycle++) {
                    Disposable running = blocked.searchKnowledge("boleto", MODEL, query, 20, null)
                            .subscribe(results -> { }, failures::add);
                    await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(5))
                            .until(() -> R2dbcSearchTestSupport.searchesWaitingForALock() == 1);
                    running.dispose();
                    assertThat(next.searchProducts(query, MODEL, 3).block(TIMEOUT)).as("cycle %d", cycle)
                            .isNotEmpty();
                }
            }
            // The race with the end of the query: cancel at any moment and use the pool again right away.
            for (int cycle = 0; cycle < 200; cycle++) {
                Disposable running = next.searchProducts(query, MODEL, 3).subscribe(results -> { }, failures::add);
                pause(ThreadLocalRandom.current().nextInt(0, 8));
                running.dispose();
                assertThat(next.searchProducts(query, MODEL, 3).block(TIMEOUT)).as("race %d", cycle).isNotEmpty();
            }
            assertThat(failures).isEmpty();
            await().atMost(CANCELLED_WITHIN).until(() -> pool.getMetrics().orElseThrow().acquiredSize() == 0);
        } finally {
            pool.close().block(TIMEOUT);
        }
    }

    @Test
    void cancellingWhileWaitingForAConnectionRunsNothing() {
        List<String> executed = new CopyOnWriteArrayList<>();
        ConnectionPool pool = R2dbcSearchTestSupport.pool(1, executed);
        try {
            io.r2dbc.spi.Connection held = Mono.from(pool.create()).block(TIMEOUT);
            executed.clear();
            Disposable waiting = new R2dbcProductVectorSearchAdapter(pool, new RetrievalSearchProperties(null),
                    RetrievalHybridProperties.defaults())
                    .searchProducts(HybridCorpusFixtures.queryVector(), MODEL, 3).subscribe();
            waiting.dispose();
            Mono.from(held.close()).block(TIMEOUT);

            await().atMost(CANCELLED_WITHIN).until(() -> pool.getMetrics().orElseThrow().acquiredSize() == 0);
            assertThat(executed).noneMatch(sql -> sql.contains("retrieval.chunk"));
        } finally {
            pool.close().block(TIMEOUT);
        }
    }

    @ParameterizedTest
    @CsvSource({"VECTOR, 1", "HYBRID, 2"})
    void cuttingTheHttpRequestStopsItsStatements(String mode, int statements) {
        String vector = String.join(",", Collections.nCopies(1024, "0.1"));
        gateway.stubFor(post(urlPathEqualTo("/v1/embeddings")).willReturn(aResponse()
                .withHeader("Content-Type", "application/json")
                .withBody("{\"data\":[{\"index\":0,\"embedding\":[" + vector + "]}]}")));

        try (R2dbcSearchTestSupport.TableLock lock = new R2dbcSearchTestSupport.TableLock("retrieval.chunk")) {
            Disposable request = WebClient.create("http://localhost:" + port).get()
                    .uri("/api/knowledge/search?query=boleto&limit=3&searchMode=" + mode)
                    .retrieve().bodyToMono(String.class).subscribe();
            await().atMost(TIMEOUT).until(() -> R2dbcSearchTestSupport.searchesWaitingForALock() == statements);

            request.dispose();

            await().atMost(CANCELLED_WITHIN).pollInterval(Duration.ofMillis(20))
                    .until(() -> R2dbcSearchTestSupport.searchesWaitingForALock() == 0);
            await().atMost(CANCELLED_WITHIN).until(() -> acquired() == 0);
        }
        assertThat(databaseClient.sql("SELECT 1 AS one").map(row -> row.get("one", Integer.class)).one()
                .block(TIMEOUT)).isEqualTo(1);
    }

    private static void pause(int millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
