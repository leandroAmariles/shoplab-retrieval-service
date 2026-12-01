package com.shoplab.retrieval.infrastructure.in.rest;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.shoplab.retrieval.application.port.in.GetCatalogSyncStatusServicePort;
import com.shoplab.retrieval.application.port.in.SearchChunksServicePort;
import com.shoplab.retrieval.application.port.in.SearchProductsServicePort;
import com.shoplab.retrieval.application.port.in.SyncCatalogServicePort;
import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.usecase.MetadataFilterValidator;
import com.shoplab.retrieval.config.RetrievalFilterProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import com.shoplab.retrieval.shared.infrastructure.in.rest.handler.GlobalExceptionHandler;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

@WebFluxTest({KnowledgeSearchController.class, CatalogSearchController.class})
@Import({RequestIdFilter.class, GlobalExceptionHandler.class,
        KnowledgeFilterControllerTests.ValidatorTestConfig.class})
class KnowledgeFilterControllerTests {

    @TestConfiguration
    static class ValidatorTestConfig {
        @Bean
        MetadataFilterValidator metadataFilterValidator(EmbeddingMetricsPort metrics) {
            return new MetadataFilterValidator(RetrievalFilterProperties.defaults(), metrics);
        }
    }

    @Autowired
    private WebTestClient webTestClient;

    @MockitoBean
    private SearchChunksServicePort searchChunks;

    @MockitoBean
    private SearchProductsServicePort searchProducts;

    @MockitoBean
    private SyncCatalogServicePort syncCatalog;

    @MockitoBean
    private GetCatalogSyncStatusServicePort syncStatus;

    @MockitoBean
    private EmbeddingMetricsPort metrics;

    @Test
    void filtersKnowledgeChunksWhenTopicsAndDocumentTypeProvided() {
        MetadataFilterCriteria expected = new MetadataFilterCriteria(
                ChunkSourceType.KNOWLEDGE, List.of("returns"), "policy", null, null, null, null);
        when(searchChunks.embeddingModel()).thenReturn("bge-m3");
        when(searchChunks.search(eq("plazo de devolucion"), eq(4), eq(expected)))
                .thenReturn(Mono.just(List.of(new SearchResult(
                        UUID.randomUUID(), UUID.randomUUID(), "returns-01-return-policy.md",
                        "Política de devoluciones", "Plazos", 0, "30 días naturales", 0.89))));

        webTestClient.get().uri(uri -> uri.path("/api/knowledge/search")
                        .queryParam("query", "plazo de devolucion")
                        .queryParam("limit", 4)
                        .queryParam("sourceType", "KNOWLEDGE")
                        .queryParam("topics", "returns")
                        .queryParam("documentType", "policy")
                        .build())
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.results.length()").isEqualTo(1)
                .jsonPath("$.results[0].source").isEqualTo("returns-01-return-policy.md");
    }

    @Test
    void returns422WhenFilterParametersAreInvalidWithoutCallingUseCase() {
        webTestClient.get().uri("/api/knowledge/search?query=reloj&sourceType=PRODUCT&minPrice=300&maxPrice=100")
                .exchange()
                .expectStatus().isEqualTo(422)
                .expectBody()
                .jsonPath("$.code").isEqualTo("SLHD_RETR_00014");

        webTestClient.get().uri("/api/knowledge/search?query=envio&sourceType=KNOWLEDGE&topics=unknown")
                .exchange()
                .expectStatus().isEqualTo(422)
                .expectBody()
                .jsonPath("$.code").isEqualTo("SLHD_RETR_00014");

        verify(searchChunks, never()).search(any(), any(), any());
    }

    @Test
    void returnsFilteredCatalogProductsWith200AndEmptyListWhenNoMatch() {
        MetadataFilterCriteria expected = new MetadataFilterCriteria(
                ChunkSourceType.PRODUCT, List.of(), null, "fashion_shoes", null, new BigDecimal("200"), true);
        when(searchProducts.embeddingModel()).thenReturn("bge-m3");
        when(searchProducts.search(eq("zapatillas"), eq(5), eq(expected)))
                .thenReturn(Mono.just(List.of(new ProductSearchResult(
                        "prod-1", "Calzado", 0.85, "fashion_calcados", "fashion_shoes",
                        new BigDecimal("129.90"), 12, true))));

        webTestClient.get().uri(uri -> uri.path("/api/knowledge/products/search")
                        .queryParam("query", "zapatillas")
                        .queryParam("limit", 5)
                        .queryParam("category", "fashion_shoes")
                        .queryParam("maxPrice", "200")
                        .queryParam("inStock", "true")
                        .build())
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.results[0].productId").isEqualTo("prod-1");
    }

    @Test
    void rejectsInvalidProductFilterWith422() {
        webTestClient.get().uri("/api/knowledge/products/search?query=reloj&minPrice=abc")
                .exchange()
                .expectStatus().isEqualTo(422)
                .expectBody()
                .jsonPath("$.code").isEqualTo("SLHD_RETR_00014");

        verify(searchProducts, never()).search(any(), any(), any());
    }
}
