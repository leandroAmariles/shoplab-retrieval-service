package com.shoplab.retrieval.application.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.shoplab.retrieval.application.port.out.CatalogMetricsPort;
import com.shoplab.retrieval.application.port.out.ProductVectorSearchPort;
import com.shoplab.retrieval.config.CatalogProperties;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.shared.exception.BusinessException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.exception.TechnicalException;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class SearchProductsUseCaseTests {

    private DeterministicEmbeddingPort embedding;
    private ProductVectorSearchPort store;
    private CatalogMetricsPort metrics;
    private SearchProductsUseCase useCase;

    @BeforeEach
    void setup() {
        embedding = new DeterministicEmbeddingPort("bge-m3");
        store = mock(ProductVectorSearchPort.class);
        metrics = mock(CatalogMetricsPort.class);
        CatalogProperties properties = new CatalogProperties("http://catalog-service:8080",
                Duration.ofSeconds(10), 200, 64, Duration.ofSeconds(90), 5, 2);
        useCase = new SearchProductsUseCase(embedding, store, metrics, properties);
    }

    @Test
    void embedsQueryAndReturnsRankedResultsUsingConfiguredModel() {
        ProductSearchResult hit = new ProductSearchResult("prod-1", "Calzado y zapatillas", 0.88,
                "fashion_calcados", "fashion_shoes", new BigDecimal("120.00"), 15, true);
        when(store.searchProducts(any(), eq("bge-m3"), eq(5))).thenReturn(Mono.just(List.of(hit)));

        StepVerifier.create(useCase.search("zapatillas para lluvia", null))
                .assertNext(results -> {
                    assertThat(results).hasSize(1);
                    assertThat(results.get(0).productId()).isEqualTo("prod-1");
                })
                .verifyComplete();

        assertThat(embedding.textsEmbedded()).isEqualTo(1);
        verify(metrics).recordSearch(any(), eq(1));
    }

    @Test
    void returnsEmptyListWhenNoProductsMatch() {
        when(store.searchProducts(any(), eq("bge-m3"), eq(10))).thenReturn(Mono.just(List.of()));

        StepVerifier.create(useCase.search("producto inexistente", 10))
                .assertNext(results -> assertThat(results).isEmpty())
                .verifyComplete();
    }

    @Test
    void rejectsBlankQueryWithoutCallingModel() {
        StepVerifier.create(useCase.search("   ", 5))
                .expectErrorSatisfies(err -> {
                    assertThat(err).isInstanceOf(BusinessException.class);
                    assertThat(((BusinessException) err).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.SEARCH_QUERY_INVALID);
                })
                .verify();

        assertThat(embedding.batches()).isZero();
    }

    @Test
    void rejectsOutOfRangeLimitWithoutCallingModel() {
        StepVerifier.create(useCase.search("zapatillas", 51))
                .expectErrorSatisfies(err -> {
                    assertThat(err).isInstanceOf(BusinessException.class);
                    assertThat(((BusinessException) err).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.SEARCH_QUERY_INVALID);
                })
                .verify();

        assertThat(embedding.batches()).isZero();
    }

    @Test
    void propagatesEmbeddingModelErrors() {
        embedding.failAlways(ResponseCodeEnum.EMBEDDING_BUDGET_EXCEEDED);

        StepVerifier.create(useCase.search("zapatillas", 5))
                .expectErrorSatisfies(err -> {
                    assertThat(err).isInstanceOf(TechnicalException.class);
                    assertThat(((TechnicalException) err).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.EMBEDDING_BUDGET_EXCEEDED);
                })
                .verify();
    }
}
