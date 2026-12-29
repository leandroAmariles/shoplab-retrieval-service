package com.shoplab.retrieval.application.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.shoplab.retrieval.application.port.out.CatalogMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.application.port.out.ProductVectorSearchPort;
import com.shoplab.retrieval.config.CatalogProperties;
import com.shoplab.retrieval.config.EmbeddingProperties;
import com.shoplab.retrieval.config.RetrievalFilterProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.SearchMode;
import com.shoplab.retrieval.shared.exception.BusinessException;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

/** The hybrid entry points of the two search use cases: what is validated first and what each branch receives. */
class SearchHybridUseCaseTests {

    private static final String MODEL = "bge-m3";
    private static final SearchResult CHUNK_A = new SearchResult(UUID.randomUUID(), UUID.randomUUID(), "a.md", "A",
            "A", 0, "texto a", 0.9);
    private static final SearchResult CHUNK_B = new SearchResult(UUID.randomUUID(), UUID.randomUUID(), "b.md", "B",
            "B", 0, "texto b", 0.4);
    private static final ProductSearchResult PRODUCT_A = new ProductSearchResult("prod-a", "Perfume", 0.7,
            "perfumaria", "perfumery", new BigDecimal("89.90"), 3, true);
    private static final ProductSearchResult PRODUCT_B = new ProductSearchResult("prod-b", "Zapatilla", 0.2,
            "calcados", "shoes", new BigDecimal("129.90"), 0, false);

    private final KnowledgeVectorSearchPort store = mock(KnowledgeVectorSearchPort.class);
    private final ProductVectorSearchPort catalog = mock(ProductVectorSearchPort.class);
    private final LexicalSearchPort lexical = mock(LexicalSearchPort.class);
    private final EmbeddingMetricsPort metrics = mock(EmbeddingMetricsPort.class);
    private final CatalogMetricsPort catalogMetrics = mock(CatalogMetricsPort.class);
    private final DeterministicEmbeddingPort embedding = new DeterministicEmbeddingPort(MODEL);
    private final HybridSearchExecutor executor = new HybridSearchExecutor(embedding, metrics,
            new RankFusionSettings(60, 4, 20, 200, Duration.ofSeconds(2), 512, List.of("stock", "precio")));
    private final MetadataFilterValidator validator = new MetadataFilterValidator(RetrievalFilterProperties.defaults(),
            metrics);
    private final SearchChunksUseCase chunks = new SearchChunksUseCase(embedding, store, metrics,
            new EmbeddingProperties(16, 5, false, "false"), validator, executor, lexical);
    private final SearchProductsUseCase products = new SearchProductsUseCase(embedding, catalog, catalogMetrics,
            new CatalogProperties("http://catalog-service:8080", Duration.ofSeconds(10), 200, 64,
                    Duration.ofSeconds(90), 5, 2), validator, executor, lexical);

    private static void assertCode(Throwable error, ResponseCodeEnum code) {
        assertThat(error).isInstanceOf(BusinessException.class);
        assertThat(((HelpdeskException) error).getResponseCode()).isEqualTo(code);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "\n"})
    void aBlankKnowledgeQueryIsRejectedBeforeTheModelOrTheDatabase(String query) {
        StepVerifier.create(chunks.searchHybrid(query, null, null))
                .expectErrorSatisfies(error -> assertCode(error, ResponseCodeEnum.SEARCH_QUERY_INVALID))
                .verify();

        assertThat(embedding.batches()).isZero();
        verify(store, never()).search(any(), anyString(), anyInt());
        verify(lexical, never()).searchKnowledge(any(), any(), any(), anyInt(), any());
    }

    @Test
    void anInvalidFilterIsRejectedBeforeTheModelIsCalled() {
        MetadataFilterCriteria invalid = new MetadataFilterCriteria(
                ChunkSourceType.KNOWLEDGE, null, null, null, new BigDecimal("1"), null, null);

        StepVerifier.create(chunks.searchHybrid("plazo", null, invalid))
                .expectErrorSatisfies(error -> assertCode(error, ResponseCodeEnum.INVALID_METADATA_FILTER))
                .verify();

        assertThat(embedding.batches()).isZero();
    }

    @Test
    void bothKnowledgeBranchesReceiveTheSameModelAndTheCandidatePoolNotTheLimit() {
        when(store.search(any(), eq(MODEL), eq(20))).thenReturn(Mono.just(List.of(CHUNK_A, CHUNK_B)));
        when(lexical.searchKnowledge(eq("plazo"), eq(MODEL), any(), eq(20), any()))
                .thenReturn(Mono.just(List.of(CHUNK_B)));

        StepVerifier.create(chunks.searchHybrid("plazo", 3, null))
                .assertNext(outcome -> {
                    assertThat(outcome.degraded()).isFalse();
                    assertThat(outcome.vectorCandidates()).isEqualTo(2);
                    assertThat(outcome.lexicalCandidates()).isEqualTo(1);
                    assertThat(outcome.hits()).extracting(hit -> hit.hit().text())
                            .containsExactly("texto b", "texto a");
                })
                .verifyComplete();

        assertThat(embedding.batches()).isEqualTo(1);
    }

    @Test
    void theKnowledgeLimitIsClampedToTheMaximumLikeTheVectorSearch() {
        when(store.search(any(), eq(MODEL), eq(200))).thenReturn(Mono.just(List.of(CHUNK_A)));
        when(lexical.searchKnowledge(any(), eq(MODEL), any(), eq(200), any())).thenReturn(Mono.just(List.of()));

        StepVerifier.create(chunks.searchHybrid("plazo", 10_000, null))
                .assertNext(outcome -> assertThat(outcome.hits()).hasSize(1))
                .verifyComplete();
    }

    @Test
    void secondaryFiltersReachBothKnowledgeBranches() {
        MetadataFilterCriteria filters = new MetadataFilterCriteria(
                ChunkSourceType.KNOWLEDGE, List.of("returns"), "policy", null, null, null, null);
        when(store.search(any(), eq(MODEL), anyInt(), eq(filters))).thenReturn(Mono.just(List.of(CHUNK_A)));
        when(lexical.searchKnowledge(any(), eq(MODEL), any(), anyInt(), eq(filters)))
                .thenReturn(Mono.just(List.of(CHUNK_A)));

        StepVerifier.create(chunks.searchHybrid("devolucion", 5, filters))
                .assertNext(outcome -> assertThat(outcome.hits().getFirst().branches()).hasSize(2))
                .verifyComplete();

        verify(store, never()).search(any(), anyString(), anyInt());
    }

    @Test
    void anEmptyHybridKnowledgeResultWarnsWhenTheStoredModelDiffers() {
        when(store.search(any(), eq(MODEL), anyInt())).thenReturn(Mono.just(List.of()));
        when(lexical.searchKnowledge(any(), any(), any(), anyInt(), any())).thenReturn(Mono.just(List.of()));
        when(store.hasChunksFromOtherModels(MODEL)).thenReturn(Mono.just(true));

        StepVerifier.create(chunks.searchHybrid("plazo", null, null))
                .assertNext(outcome -> assertThat(outcome.hits()).isEmpty())
                .verifyComplete();

        verify(store).hasChunksFromOtherModels(MODEL);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {" "})
    void aBlankProductQueryIsRejectedBeforeTheModel(String query) {
        StepVerifier.create(products.searchHybrid(query, null, null))
                .expectErrorSatisfies(error -> assertCode(error, ResponseCodeEnum.SEARCH_QUERY_INVALID))
                .verify();

        assertThat(embedding.batches()).isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, 101})
    void aProductLimitOutOfRangeIsRejectedBeforeTheModel(int limit) {
        StepVerifier.create(products.searchHybrid("perfume", limit, null))
                .expectErrorSatisfies(error -> assertCode(error, ResponseCodeEnum.SEARCH_QUERY_INVALID))
                .verify();

        assertThat(embedding.batches()).isZero();
    }

    @Test
    void bothProductBranchesReceiveTheTrimmedQueryAndTheDefaultFilters() {
        when(catalog.searchProducts(any(), eq(MODEL), eq(20))).thenReturn(Mono.just(List.of(PRODUCT_A, PRODUCT_B)));
        when(lexical.searchProducts(eq("perfume 89.90"), eq(MODEL), any(), eq(20), any()))
                .thenReturn(Mono.just(List.of(PRODUCT_A)));

        StepVerifier.create(products.searchHybrid("  perfume 89.90  ", null, null))
                .assertNext(outcome -> {
                    assertThat(outcome.hits()).extracting(hit -> hit.hit().productId())
                            .containsExactly("prod-a", "prod-b");
                    assertThat(outcome.hits().getFirst().branches()).hasSize(2);
                })
                .verifyComplete();

        verify(catalogMetrics).recordSearch(any(Duration.class), eq(2));
    }

    @Test
    void productFiltersReachBothBranches() {
        MetadataFilterCriteria filters = new MetadataFilterCriteria(
                ChunkSourceType.PRODUCT, null, null, "perfumaria", null, null, true);
        when(catalog.searchProducts(any(), eq(MODEL), anyInt(), eq(filters)))
                .thenReturn(Mono.just(List.of(PRODUCT_A)));
        when(lexical.searchProducts(any(), eq(MODEL), any(), anyInt(), eq(filters)))
                .thenReturn(Mono.just(List.of(PRODUCT_A)));

        StepVerifier.create(products.searchHybrid("perfume", 3, filters))
                .assertNext(outcome -> assertThat(outcome.hits()).hasSize(1))
                .verifyComplete();

        verify(catalog, never()).searchProducts(any(), anyString(), anyInt());
    }

    @Test
    void anUnsupportedPortDoesNotPretendToSearch() {
        com.shoplab.retrieval.application.port.in.SearchChunksServicePort legacy =
                new com.shoplab.retrieval.application.port.in.SearchChunksServicePort() {
                    @Override
                    public Mono<List<SearchResult>> search(String query, Integer limit) {
                        return Mono.just(List.of());
                    }

                    @Override
                    public String embeddingModel() {
                        return MODEL;
                    }
                };

        StepVerifier.create(legacy.searchHybrid("x", null, null))
                .expectError(UnsupportedOperationException.class)
                .verify();
    }

    @Test
    void parseSearchModeAcceptsOnlyTheExactNamesAndDefaultsToVector() {
        assertThat(validator.parseSearchMode(null)).isEqualTo(SearchMode.VECTOR);
        assertThat(validator.parseSearchMode("VECTOR")).isEqualTo(SearchMode.VECTOR);
        assertThat(validator.parseSearchMode("HYBRID")).isEqualTo(SearchMode.HYBRID);

        for (String invalid : List.of("hybrid", "Hybrid", "", " ", "FULLTEXT", "HYBRID,VECTOR")) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> validator.parseSearchMode(invalid))
                    .isInstanceOf(BusinessException.class)
                    .satisfies(error -> assertThat(((HelpdeskException) error).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.INVALID_SEARCH_MODE));
        }
        verify(metrics, org.mockito.Mockito.times(6)).recordFilterValidationError("invalid_search_mode");
    }
}
