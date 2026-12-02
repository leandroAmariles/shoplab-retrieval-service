package com.shoplab.retrieval.infrastructure.in.rest;

import static org.assertj.core.api.Assertions.assertThat;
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
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import com.shoplab.retrieval.shared.infrastructure.in.rest.handler.GlobalExceptionHandler;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

/**
 * SC-004 (specs/LAB-35): without {@code searchMode}, or with {@code VECTOR}, the answer is byte for byte the one the
 * service gave before the hybrid search existed, and the hybrid path is never touched.
 */
@WebFluxTest({KnowledgeSearchController.class, CatalogSearchController.class})
@Import({RequestIdFilter.class, GlobalExceptionHandler.class, KnowledgeSearchCompatibilityTests.ValidatorConfig.class})
class KnowledgeSearchCompatibilityTests {

    @TestConfiguration
    static class ValidatorConfig {
        @Bean
        MetadataFilterValidator metadataFilterValidator(EmbeddingMetricsPort metrics) {
            return new MetadataFilterValidator(RetrievalFilterProperties.defaults(), metrics);
        }
    }

    /** The answer of the knowledge search as it was published before LAB-35. */
    private static final String KNOWLEDGE_BEFORE_LAB_35 = "{\"model\":\"bge-m3\",\"results\":[{\"source\":"
            + "\"returns-01.md\",\"title\":\"Política de devoluciones\",\"section\":\"Plazos\",\"position\":2,"
            + "\"score\":0.81,\"text\":\"Treinta días naturales\"}]}";

    /** The answer of the product search as it was published before LAB-35. */
    private static final String PRODUCTS_BEFORE_LAB_35 = "{\"model\":\"bge-m3\",\"results\":[{\"productId\":"
            + "\"prod-07\",\"content\":\"Perfume\",\"score\":0.4,\"category\":\"perfumaria\",\"categoryEn\":"
            + "\"perfumery\",\"referencePrice\":89.90,\"stock\":3,\"inStock\":true}]}";

    private static final String[] HYBRID_FIELDS = {"\"mode\"", "\"degraded\"", "\"degradationReason\"",
        "\"vectorCandidates\"", "\"lexicalCandidates\"", "\"fusedScore\"", "\"branches\""};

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

    private String body(String uri) {
        return webTestClient.get().uri(uri).exchange().expectStatus().isOk()
                .expectBody(String.class).returnResult().getResponseBody();
    }

    private void stubKnowledge() {
        SearchResult result = new SearchResult(UUID.randomUUID(), UUID.randomUUID(), "returns-01.md",
                "Política de devoluciones", "Plazos", 2, "Treinta días naturales", 0.81);
        when(searchChunks.embeddingModel()).thenReturn("bge-m3");
        when(searchChunks.search(eq("plazo"), any())).thenReturn(Mono.just(List.of(result)));
    }

    private void stubProducts() {
        when(searchProducts.embeddingModel()).thenReturn("bge-m3");
        when(searchProducts.search(eq("perfume"), any())).thenReturn(Mono.just(List.of(
                new ProductSearchResult("prod-07", "Perfume", 0.4, "perfumaria", "perfumery",
                        new BigDecimal("89.90"), 3, true))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"/api/knowledge/search?query=plazo", "/api/knowledge/search?query=plazo&searchMode=VECTOR"})
    void theKnowledgeAnswerWithoutHybridIsExactlyThePreviousOne(String uri) {
        stubKnowledge();

        String body = body(uri);

        assertThat(body).isEqualTo(KNOWLEDGE_BEFORE_LAB_35);
        assertThat(body).doesNotContain(HYBRID_FIELDS);
        verify(searchChunks, never()).searchHybrid(any(), any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"/api/knowledge/products/search?query=perfume",
        "/api/knowledge/products/search?query=perfume&searchMode=VECTOR"})
    void theProductAnswerWithoutHybridIsExactlyThePreviousOne(String uri) {
        stubProducts();

        String body = body(uri);

        assertThat(body).isEqualTo(PRODUCTS_BEFORE_LAB_35);
        assertThat(body).doesNotContain(HYBRID_FIELDS);
        verify(searchProducts, never()).searchHybrid(any(), any(), any());
    }
}
