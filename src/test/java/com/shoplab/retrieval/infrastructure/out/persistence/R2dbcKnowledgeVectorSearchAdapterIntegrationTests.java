package com.shoplab.retrieval.infrastructure.out.persistence;

import static com.shoplab.retrieval.support.HybridCorpusFixtures.MODEL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.config.RetrievalSearchProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.HybridCorpusFixtures;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.spi.ConnectionFactory;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

/** The R2DBC vector search over the knowledge base: eligibility, filters, errors and settings (specs/LAB-139). */
class R2dbcKnowledgeVectorSearchAdapterIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private KnowledgeVectorSearchPort adapter;

    @Autowired
    private DatabaseClient databaseClient;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @BeforeEach
    void seed() {
        // Dead entries of other tests make a filtered HNSW search inexact: start from a vacuumed table.
        jdbc.execute("VACUUM retrieval.chunk");
        HybridCorpusFixtures.seed(jdbc);
    }

    @AfterEach
    void clean() {
        HybridCorpusFixtures.clean(jdbc);
    }

    private static MetadataFilterCriteria knowledge(List<String> topics, String documentType) {
        return new MetadataFilterCriteria(ChunkSourceType.KNOWLEDGE, topics, documentType, null, null, null, null);
    }

    @Test
    void theBeanIsTheR2dbcAdapter() {
        assertThat(adapter).isInstanceOf(R2dbcKnowledgeVectorSearchAdapter.class);
    }

    @Test
    void findsTheNearestChunksFirstAndOnlyThoseOfTheActiveModel() {
        StepVerifier.create(adapter.search(HybridCorpusFixtures.queryVector(), MODEL, 50))
                .assertNext(results -> {
                    assertThat(results).extracting(SearchResult::text)
                            .containsSubsequence(HybridCorpusFixtures.PARAPHRASE, HybridCorpusFixtures.CARDS,
                                    HybridCorpusFixtures.METHODS)
                            .doesNotContain(HybridCorpusFixtures.OTHER_MODEL_BOLETO,
                                    HybridCorpusFixtures.NO_VECTOR_BOLETO, HybridCorpusFixtures.SHOE);
                    assertThat(results).extracting(SearchResult::score).isSortedAccordingTo(
                            java.util.Comparator.reverseOrder());
                })
                .expectComplete().verify(TIMEOUT);
    }

    @Test
    void appliesTheTopicAndDocumentTypeFilters() {
        List<SearchResult> results = adapter.search(HybridCorpusFixtures.queryVector(), MODEL, 50,
                knowledge(List.of("returns"), "faq")).block(TIMEOUT);

        assertThat(results).extracting(SearchResult::text).contains(HybridCorpusFixtures.REPETITIVE)
                .doesNotContain(HybridCorpusFixtures.PARAPHRASE, HybridCorpusFixtures.CARDS);
        assertThat(adapter.search(HybridCorpusFixtures.queryVector(), MODEL, 5,
                knowledge(List.of("privacy"), "faq")).block(TIMEOUT)).noneMatch(result -> result.source()
                        .startsWith("lab35-"));
    }

    @Test
    void searchingTheProductSourcePresentsProductTitleAndSection() {
        List<SearchResult> results = adapter.search(HybridCorpusFixtures.queryVector(), MODEL, 50,
                MetadataFilterCriteria.defaultProduct()).block(TIMEOUT);

        assertThat(results).filteredOn(result -> result.text().equals(HybridCorpusFixtures.SHOE)).singleElement()
                .satisfies(shoe -> {
                    assertThat(shoe.title()).isEqualTo("Fashion shoes");
                    assertThat(shoe.section()).isEqualTo("Ref. lab35-sh · R$ 129.90 · En stock (15)");
                });
    }

    @Test
    void reportsChunksOfOtherModels() {
        assertThat(adapter.hasChunksFromOtherModels(MODEL).block(TIMEOUT)).isTrue();
    }

    @Test
    void aVectorOfTheWrongSizeIsRejectedBeforeAnyQuery() {
        List<String> executed = new CopyOnWriteArrayList<>();
        ConnectionPool pool = R2dbcSearchTestSupport.pool(1, executed);
        try {
            KnowledgeVectorSearchPort own = adapterOn(pool, 40, Duration.ofSeconds(5));
            for (float[] wrong : new float[][] {null, new float[768]}) {
                StepVerifier.create(own.search(wrong, MODEL, 3))
                        .expectErrorMatches(error -> R2dbcSearchTestSupport.isCode(error,
                                ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH))
                        .verify(TIMEOUT);
                StepVerifier.create(own.search(wrong, MODEL, 3, knowledge(List.of("returns"), null)))
                        .expectError().verify(TIMEOUT);
            }
            assertThat(executed).isEmpty();
        } finally {
            pool.close().block(TIMEOUT);
        }
    }

    @Test
    void theStatementTimeoutOfAVectorSearchIsADatabaseFailureAndReleasesItsConnection() {
        ConnectionPool pool = R2dbcSearchTestSupport.pool(1);
        try (R2dbcSearchTestSupport.TableLock lock = new R2dbcSearchTestSupport.TableLock("retrieval.chunk")) {
            StepVerifier.create(adapterOn(pool, 40, Duration.ofMillis(300))
                            .search(HybridCorpusFixtures.queryVector(), MODEL, 3))
                    .expectErrorMatches(error -> R2dbcSearchTestSupport.isCode(error,
                            ResponseCodeEnum.DATABASE_UNAVAILABLE))
                    .verify(TIMEOUT);
            assertThat(pool.getMetrics().orElseThrow().acquiredSize()).isZero();
        } finally {
            pool.close().block(TIMEOUT);
        }
    }

    /** {@code SET LOCAL} ends with its transaction: the one connection of the pool stays as PostgreSQL gave it. */
    @Test
    void theSettingsNeverLeakToTheNextUseOfTheConnection() {
        List<String> executed = new CopyOnWriteArrayList<>();
        ConnectionPool pool = R2dbcSearchTestSupport.pool(1, executed);
        try {
            KnowledgeVectorSearchPort own = adapterOn(pool, 64, Duration.ofSeconds(7));
            own.search(HybridCorpusFixtures.queryVector(), MODEL, 3).block(TIMEOUT);
            assertThat(executed).contains("SET LOCAL hnsw.iterative_scan = relaxed_order",
                    "SET LOCAL hnsw.ef_search = 64", "SET LOCAL statement_timeout = 7000");
            assertThat(settingsInside(pool)).containsExactly("64", "relaxed_order", "7s");
            assertNoLeak(pool);

            StepVerifier.create(own.search(HybridCorpusFixtures.queryVector(), MODEL, -1))
                    .expectErrorMatches(error -> R2dbcSearchTestSupport.isCode(error,
                            ResponseCodeEnum.DATABASE_UNAVAILABLE))
                    .verify(TIMEOUT);
            assertNoLeak(pool);

            try (R2dbcSearchTestSupport.TableLock lock = new R2dbcSearchTestSupport.TableLock("retrieval.chunk")) {
                Disposable running = own.search(HybridCorpusFixtures.queryVector(), MODEL, 3).subscribe();
                await().atMost(TIMEOUT).until(() -> R2dbcSearchTestSupport.searchesWaitingForALock() == 1);
                running.dispose();
                await().atMost(TIMEOUT).until(() -> pool.getMetrics().orElseThrow().acquiredSize() == 0);
            }
            assertNoLeak(pool);
        } finally {
            pool.close().block(TIMEOUT);
        }
    }

    private KnowledgeVectorSearchPort adapterOn(ConnectionFactory factory, int efSearch, Duration timeout) {
        return new R2dbcKnowledgeVectorSearchAdapter(factory, databaseClient,
                new RetrievalSearchProperties(efSearch), R2dbcSearchTestSupport.branchTimeout(timeout));
    }

    private static List<String> settingsInside(ConnectionFactory factory) {
        return new R2dbcCancellableSearch(factory).query(
                R2dbcCancellableSearch.vectorSettings(64, Duration.ofSeconds(7)),
                "SELECT current_setting('hnsw.ef_search', true) || ' ' || current_setting('hnsw.iterative_scan', true)"
                        + " || ' ' || current_setting('statement_timeout', true) AS value",
                List.of(), row -> row.get("value", String.class))
                .map(rows -> List.of(rows.get(0).split(" "))).block(TIMEOUT);
    }

    private static void assertNoLeak(ConnectionPool pool) {
        List<String> values = Flux.usingWhen(Mono.from(pool.create()),
                connection -> Flux.from(connection.createStatement(
                        "SELECT COALESCE(current_setting('hnsw.ef_search', true), '') AS ef, "
                        + "COALESCE(current_setting('hnsw.iterative_scan', true), '') AS scan, "
                        + "current_setting('statement_timeout', true) AS timeout").execute())
                        .concatMap(result -> result.map(row -> List.of(row.get("ef", String.class),
                                row.get("scan", String.class), row.get("timeout", String.class))))
                        .concatMapIterable(list -> list),
                io.r2dbc.spi.Connection::close)
                .collectList().block(TIMEOUT);
        assertThat(values.get(0)).isNotEqualTo("64");
        assertThat(values.get(1)).isNotEqualTo("relaxed_order");
        assertThat(values.get(2)).isEqualTo("0");
    }
}
