package com.shoplab.retrieval.infrastructure.out.persistence;

import static com.shoplab.retrieval.support.HybridCorpusFixtures.MODEL;
import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.application.usecase.HybridSearchExecutor;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.DegradationReason;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.HybridCorpusFixtures;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.test.StepVerifier;

/** The R2DBC full-text branch: exact terms, accents, hostile input, filters and timeout (specs/LAB-35, LAB-139). */
class R2dbcLexicalSearchAdapterIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final int CANDIDATES = 20;

    @Autowired
    private LexicalSearchPort adapter;

    @Autowired
    private KnowledgeVectorSearchPort vectorSearch;

    @Autowired
    private DatabaseClient databaseClient;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @BeforeEach
    void seed() {
        HybridCorpusFixtures.seed(jdbc);
    }

    @AfterEach
    void clean() {
        HybridCorpusFixtures.clean(jdbc);
    }

    private List<SearchResult> knowledge(String query, float[] vector) {
        return adapter.searchKnowledge(query, MODEL, vector, CANDIDATES, MetadataFilterCriteria.defaultKnowledge())
                .block(TIMEOUT);
    }

    @Test
    void theBeanIsTheR2dbcAdapter() {
        assertThat(adapter).isInstanceOf(R2dbcLexicalSearchAdapter.class);
    }

    @Test
    void findsTheChunksThatHoldTheTermIgnoringAccentsWithTheirCosine() {
        List<SearchResult> results = knowledge("BOLETO BANCARIO", HybridCorpusFixtures.queryVector());

        assertThat(results).extracting(SearchResult::text).contains(HybridCorpusFixtures.BOLETO)
                .doesNotContain(HybridCorpusFixtures.OTHER_MODEL_BOLETO, HybridCorpusFixtures.NO_VECTOR_BOLETO);
        assertThat(results).allSatisfy(result -> assertThat(result.score()).isNotZero());
    }

    @Test
    void withoutAQueryVectorTheScoreIsZero() {
        assertThat(knowledge("boleto", null)).extracting(SearchResult::text).contains(HybridCorpusFixtures.BOLETO);
        assertThat(knowledge("boleto", null)).allSatisfy(result -> assertThat(result.score()).isZero());
        assertThat(adapter.searchProducts("perfumery", MODEL, null, CANDIDATES,
                MetadataFilterCriteria.defaultProduct()).block(TIMEOUT))
                .extracting(ProductSearchResult::productId).contains(HybridCorpusFixtures.PERFUME_ID);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "   ", "...!!!", "de la y", "boleto & | ! ' \\ :*", "'); DROP TABLE x;--",
        "a:*  <-> !b"})
    void whatTheUserTypesIsNeverReadAsSyntax(String query) {
        StepVerifier.create(adapter.searchKnowledge(query, MODEL, HybridCorpusFixtures.queryVector(), CANDIDATES,
                        MetadataFilterCriteria.defaultKnowledge()))
                .expectNextCount(1)
                .expectComplete().verify(TIMEOUT);
    }

    @Test
    void theTermsBeyondTheLimitOfCharactersAreNotAnalysed() {
        assertThat(knowledge("x".repeat(512) + " boleto", null)).isEmpty();
        assertThat(knowledge("boleto " + "x".repeat(600), null)).isNotEmpty();
    }

    @Test
    void theCatalogIgnoresItsBoilerplateTermsAndAppliesItsFilters() {
        assertThat(adapter.searchProducts("producto precio stock", MODEL, null, CANDIDATES, null).block(TIMEOUT))
                .isEmpty();
        assertThat(adapter.searchProducts("fashion_shoes", MODEL, null, CANDIDATES, new MetadataFilterCriteria(
                ChunkSourceType.PRODUCT, List.of(), null, null, null, null, false)).block(TIMEOUT))
                .extracting(ProductSearchResult::productId).containsExactly(HybridCorpusFixtures.SHOE_OUT_ID);
    }

    @Test
    void appliesTheKnowledgeFiltersAndSearchesTheProductSource() {
        assertThat(adapter.searchKnowledge("boleto", MODEL, null, CANDIDATES, new MetadataFilterCriteria(
                ChunkSourceType.KNOWLEDGE, List.of("returns"), null, null, null, null, null)).block(TIMEOUT))
                .isEmpty();
        assertThat(adapter.searchKnowledge("perfumery", MODEL, null, CANDIDATES,
                MetadataFilterCriteria.defaultProduct()).block(TIMEOUT))
                .extracting(SearchResult::title).contains("Perfumery");
    }

    @Test
    void aVectorOfTheWrongSizeIsRejected() {
        StepVerifier.create(adapter.searchKnowledge("boleto", MODEL, new float[8], CANDIDATES, null))
                .expectError().verify(TIMEOUT);
    }

    @Test
    void aLexicalBranchThatIsTooSlowDegradesTheHybridSearchAsATimeout() {
        float[] query = HybridCorpusFixtures.queryVector();
        HybridSearchExecutor executor = new HybridSearchExecutor(
                new DeterministicEmbeddingPort(MODEL), silentMetrics(),
                new RankFusionSettings(60, 4, 20, 200, Duration.ofSeconds(2), 512, List.of()));

        try (R2dbcSearchTestSupport.TableLock lock =
                new R2dbcSearchTestSupport.TableLock("retrieval.chunk_lexical")) {
            StepVerifier.create(executor.<SearchResult, String>execute("boleto", 3, ChunkSourceType.KNOWLEDGE,
                            result -> result.chunkId().toString(), new HybridSearchExecutor.Branches<>(
                                    (vector, candidates) -> vectorSearch.search(query, MODEL, candidates),
                                    (vector, candidates) -> adapter.searchKnowledge("boleto", MODEL, vector,
                                            candidates, null))))
                    .assertNext(outcome -> {
                        assertThat(outcome.degraded()).isTrue();
                        assertThat(outcome.reason()).isEqualTo(DegradationReason.LEXICAL_TIMEOUT);
                    })
                    .expectComplete().verify(TIMEOUT);
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2))
                    .until(() -> R2dbcSearchTestSupport.searchesWaitingForALock() == 0);
        }
        assertThat(databaseClient.sql("SELECT 1 AS one").map(row -> row.get("one", Integer.class)).one()
                .block(TIMEOUT)).isEqualTo(1);
    }

    private static EmbeddingMetricsPort silentMetrics() {
        return org.mockito.Mockito.mock(EmbeddingMetricsPort.class);
    }
}
