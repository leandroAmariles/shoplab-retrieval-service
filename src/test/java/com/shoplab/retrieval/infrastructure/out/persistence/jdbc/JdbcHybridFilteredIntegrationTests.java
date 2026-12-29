package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import static com.shoplab.retrieval.support.HybridCorpusFixtures.BOLETO;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.CARDS;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.MODEL;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.NO_VECTOR_BOLETO;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.OTHER_MODEL_BOLETO;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.PERFUME_ID;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.REPETITIVE;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.SHOE_ID;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.SHOE_OUT_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.shoplab.retrieval.application.port.out.CatalogMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.application.usecase.HybridSearchExecutor;
import com.shoplab.retrieval.application.usecase.MetadataFilterValidator;
import com.shoplab.retrieval.application.usecase.SearchChunksUseCase;
import com.shoplab.retrieval.application.usecase.SearchProductsUseCase;
import com.shoplab.retrieval.config.CatalogProperties;
import com.shoplab.retrieval.config.EmbeddingProperties;
import com.shoplab.retrieval.config.RetrievalFilterProperties;
import com.shoplab.retrieval.domain.model.FusedHit;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.domain.model.enums.RetrievalBranch;
import com.shoplab.retrieval.support.HybridCorpusFixtures;
import com.shoplab.retrieval.support.PostgresTest;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import reactor.core.publisher.Mono;

/**
 * The whole hybrid search, from the use case to PostgreSQL, with the real adapters and the same filters on both
 * branches (specs/LAB-35 FR-006, FR-011): a chunk that does not meet them is never returned by either branch.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"shoplab.persistence.mode=jdbc", "shoplab.retrieval.embedding.auto-index=false"})
@PostgresTest
class JdbcHybridFilteredIntegrationTests {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private JdbcKnowledgeVectorSearchAdapter knowledgeStore;

    @Autowired
    private JdbcProductVectorSearchAdapter catalogStore;

    @Autowired
    private JdbcLexicalSearchAdapter lexical;

    private SearchChunksUseCase chunks;
    private SearchProductsUseCase products;

    /** Every query embeds to the same vector, so the vector ranking depends only on the corpus. */
    private final EmbeddingPort fixedEmbedding = new EmbeddingPort() {
        @Override
        public Mono<List<float[]>> embed(List<String> texts, EmbeddingPurpose purpose) {
            return Mono.just(texts.stream().map(text -> HybridCorpusFixtures.queryVector()).toList());
        }

        @Override
        public String modelName() {
            return MODEL;
        }
    };

    @BeforeEach
    void seed() {
        HybridCorpusFixtures.seed(jdbc);
        EmbeddingMetricsPort metrics = mock(EmbeddingMetricsPort.class);
        MetadataFilterValidator validator = new MetadataFilterValidator(RetrievalFilterProperties.defaults(),
                metrics);
        RankFusionSettings defaults = new RankFusionSettings(60, 4, 20, 200, Duration.ofSeconds(5), 512,
                List.of("stock", "precio"));
        HybridSearchExecutor executor = new HybridSearchExecutor(fixedEmbedding, metrics, defaults);
        chunks = new SearchChunksUseCase(fixedEmbedding, knowledgeStore, metrics,
                new EmbeddingProperties(16, 5, false, "false"), validator, executor, lexical);
        products = productsWith(defaults);
    }

    private SearchProductsUseCase productsWith(RankFusionSettings settings) {
        EmbeddingMetricsPort metrics = mock(EmbeddingMetricsPort.class);
        return new SearchProductsUseCase(fixedEmbedding, catalogStore, mock(CatalogMetricsPort.class),
                new CatalogProperties("http://catalog-service:8080", Duration.ofSeconds(10), 200, 64,
                        Duration.ofSeconds(90), 5, 2),
                new MetadataFilterValidator(RetrievalFilterProperties.defaults(), metrics),
                new HybridSearchExecutor(fixedEmbedding, metrics, settings), lexical);
    }

    @AfterEach
    void clean() {
        HybridCorpusFixtures.clean(jdbc);
    }

    private HybridSearchOutcome<SearchResult> knowledge(String query, MetadataFilterCriteria filters) {
        return chunks.searchHybrid(query, 10, filters).block();
    }

    private HybridSearchOutcome<ProductSearchResult> catalog(String query, MetadataFilterCriteria filters) {
        return products.searchHybrid(query, 10, filters).block();
    }

    private static List<String> texts(HybridSearchOutcome<SearchResult> outcome) {
        return outcome.hits().stream().map(hit -> hit.hit().text()).toList();
    }

    private static List<String> ids(HybridSearchOutcome<ProductSearchResult> outcome) {
        return outcome.hits().stream().map(hit -> hit.hit().productId()).toList();
    }

    private static MetadataFilterCriteria knowledgeFilters(List<String> topics, String documentType) {
        return new MetadataFilterCriteria(ChunkSourceType.KNOWLEDGE, topics, documentType, null, null, null, null);
    }

    private static MetadataFilterCriteria productFilters(String category, String min, String max, Boolean inStock) {
        return new MetadataFilterCriteria(ChunkSourceType.PRODUCT, null, null, category,
                min == null ? null : new BigDecimal(min), max == null ? null : new BigDecimal(max), inStock);
    }

    @Test
    void theTopicFilterLimitsBothBranchesToTheSameDocuments() {
        HybridSearchOutcome<SearchResult> outcome = knowledge("boleto tarjetas", knowledgeFilters(List.of("payments"),
                null));

        assertThat(texts(outcome)).contains(BOLETO, CARDS)
                .allMatch(text -> !text.contains("Reembolsos") && !text.contains("Envío"));
        FusedHit<SearchResult> boleto = outcome.hits().stream().filter(hit -> BOLETO.equals(hit.hit().text()))
                .findFirst().orElseThrow();
        assertThat(boleto.branches()).contains(RetrievalBranch.LEXICAL);
    }

    @Test
    void theDocumentTypeFilterExcludesWhatOnlyTheOtherBranchWouldHaveFound() {
        assertThat(texts(knowledge("devolución plazo", knowledgeFilters(List.of("returns"), "faq"))))
                .containsExactly(REPETITIVE);
        assertThat(texts(knowledge("devolución plazo", knowledgeFilters(List.of("returns"), "policy"))))
                .doesNotContain(REPETITIVE);
    }

    @Test
    void chunksWithoutEmbeddingOrOfAnotherModelNeverAppearInAnyBranch() {
        List<String> found = texts(knowledge("boleto bancário", MetadataFilterCriteria.defaultKnowledge()));

        assertThat(found).contains(BOLETO).doesNotContain(OTHER_MODEL_BOLETO, NO_VECTOR_BOLETO);
    }

    @Test
    void aKnowledgeSearchNeverReturnsProductsEvenWhenTheirTextMatches() {
        HybridSearchOutcome<SearchResult> outcome = knowledge("perfumaria fashion_shoes stock",
                MetadataFilterCriteria.defaultKnowledge());

        assertThat(texts(outcome)).noneMatch(text -> text.startsWith("Producto de catálogo"));
    }

    @Test
    void aProductSearchNeverReturnsKnowledgeEvenWhenItsTextMatches() {
        HybridSearchOutcome<ProductSearchResult> outcome = catalog("boleto bancário tarjetas",
                MetadataFilterCriteria.defaultProduct());

        assertThat(outcome.hits()).extracting(hit -> hit.hit().content())
                .noneMatch(content -> content.contains("boleto") || content.contains("tarjetas"));
    }

    @Test
    void theCategoryFilterAcceptsBothTheOriginalAndTheTranslatedName() {
        assertThat(ids(catalog("zapatillas", productFilters("fashion_calcados", null, null, null))))
                .containsExactlyInAnyOrder(SHOE_ID, SHOE_OUT_ID);
        assertThat(ids(catalog("zapatillas", productFilters("fashion_shoes", null, null, null))))
                .containsExactlyInAnyOrder(SHOE_ID, SHOE_OUT_ID);
        assertThat(ids(catalog("zapatillas", productFilters("perfumaria", null, null, null))))
                .doesNotContain(SHOE_ID, SHOE_OUT_ID);
    }

    @Test
    void thePriceRangeIsInclusiveOnBothBranches() {
        assertThat(ids(catalog("fashion_shoes", productFilters("fashion_calcados", "100", null, null))))
                .containsExactly(SHOE_ID);
        assertThat(ids(catalog("fashion_shoes", productFilters("fashion_calcados", null, "99.00", null))))
                .containsExactly(SHOE_OUT_ID);
        assertThat(ids(catalog("fashion_shoes", productFilters("fashion_calcados", "99.00", "129.90", null))))
                .containsExactlyInAnyOrder(SHOE_ID, SHOE_OUT_ID);
        assertThat(ids(catalog("fashion_shoes", productFilters(null, null, "99.00", null))))
                .containsExactlyInAnyOrder(SHOE_OUT_ID, PERFUME_ID);
    }

    @Test
    void theStockFilterExcludesTheProductThatIsOutOfStock() {
        assertThat(ids(catalog("fashion_shoes", productFilters("fashion_calcados", null, null, true))))
                .containsExactly(SHOE_ID);
        assertThat(ids(catalog("fashion_shoes", productFilters(null, null, null, false))))
                .containsExactly(SHOE_OUT_ID);
    }

    @Test
    void aProductFoundOnlyByTheTextBranchMeetsEveryFilterAndCarriesItsCosine() {
        // Two candidates per branch: the vector branch keeps the two shoes, so only the text branch brings the perfume.
        SearchProductsUseCase narrow = productsWith(new RankFusionSettings(60, 1, 1, 200, Duration.ofSeconds(5), 512,
                List.of("stock", "precio")));

        HybridSearchOutcome<ProductSearchResult> outcome = narrow.searchHybrid("perfumaria", 2,
                productFilters(null, "80", "130", null)).block();

        FusedHit<ProductSearchResult> hit = outcome.hits().stream()
                .filter(found -> PERFUME_ID.equals(found.hit().productId())).findFirst().orElseThrow();
        assertThat(hit.branches()).containsExactly(RetrievalBranch.LEXICAL);
        assertThat(hit.hit().score()).isBetween(-0.3, 0.3).isNotZero();
        assertThat(hit.hit().inStock()).isTrue();
        assertThat(hit.hit().referencePrice()).isEqualByComparingTo("89.90");
        assertThat(outcome.vectorCandidates()).isEqualTo(2);
        assertThat(outcome.lexicalCandidates()).isEqualTo(1);
    }

    @Test
    void aCombinationWithoutMatchesIsAnEmptyListNotAnError() {
        HybridSearchOutcome<ProductSearchResult> outcome = catalog("perfumaria",
                productFilters("perfumaria", "500", null, null));

        assertThat(outcome.hits()).isEmpty();
        assertThat(outcome.degraded()).isFalse();
    }
}
