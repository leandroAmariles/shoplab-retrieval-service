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
import com.shoplab.retrieval.domain.model.FusedHit;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.DegradationReason;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import com.shoplab.retrieval.shared.infrastructure.in.rest.handler.GlobalExceptionHandler;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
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

/** The {@code searchMode} parameter of both search endpoints and the additive fields of the hybrid answer (LAB-35). */
@WebFluxTest({KnowledgeSearchController.class, CatalogSearchController.class})
@Import({RequestIdFilter.class, GlobalExceptionHandler.class, KnowledgeHybridControllerTests.ValidatorTestConfig.class})
class KnowledgeHybridControllerTests {

    @TestConfiguration
    static class ValidatorTestConfig {
        @Bean
        MetadataFilterValidator metadataFilterValidator(EmbeddingMetricsPort metrics) {
            return new MetadataFilterValidator(RetrievalFilterProperties.defaults(), metrics);
        }
    }

    private static final SearchResult CHUNK = new SearchResult(UUID.randomUUID(), UUID.randomUUID(),
            "returns-01.md", "Política de devoluciones", "Plazos", 2, "Treinta días naturales", 0.81);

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
    void hybridKnowledgeSearchPublishesTheFusedScoreTheBranchesAndTheMode() {
        when(searchChunks.embeddingModel()).thenReturn("bge-m3");
        when(searchChunks.searchHybrid(eq("boleto bancario"), eq(3), eq(MetadataFilterCriteria.defaultKnowledge())))
                .thenReturn(Mono.just(HybridSearchOutcome.complete(
                        List.of(new FusedHit<>(CHUNK, 0.0327, 1, 2)), 4, 2)));

        webTestClient.get().uri("/api/knowledge/search?query=boleto bancario&limit=3&searchMode=HYBRID")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.model").isEqualTo("bge-m3")
                .jsonPath("$.mode").isEqualTo("HYBRID")
                .jsonPath("$.degraded").isEqualTo(false)
                .jsonPath("$.degradationReason").doesNotExist()
                .jsonPath("$.vectorCandidates").isEqualTo(4)
                .jsonPath("$.lexicalCandidates").isEqualTo(2)
                .jsonPath("$.results[0].score").isEqualTo(0.81)
                .jsonPath("$.results[0].fusedScore").isEqualTo(0.0327)
                .jsonPath("$.results[0].branches[0]").isEqualTo("VECTOR")
                .jsonPath("$.results[0].branches[1]").isEqualTo("LEXICAL");
    }

    @Test
    void aDegradedHybridAnswerSaysWhyAndKeepsTheResults() {
        when(searchChunks.embeddingModel()).thenReturn("bge-m3");
        when(searchChunks.searchHybrid(any(), any(), any()))
                .thenReturn(Mono.just(HybridSearchOutcome.degraded(
                        List.of(new FusedHit<>(CHUNK, 0.0164, null, 1)), DegradationReason.EMBEDDING_TIMEOUT, 0, 1)));

        webTestClient.get().uri("/api/knowledge/search?query=boleto&searchMode=HYBRID")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.degraded").isEqualTo(true)
                .jsonPath("$.degradationReason").isEqualTo("EMBEDDING_TIMEOUT")
                .jsonPath("$.results[0].branches.length()").isEqualTo(1)
                .jsonPath("$.results[0].branches[0]").isEqualTo("LEXICAL");
    }

    @Test
    void theMetadataFiltersTravelWithTheHybridSearch() {
        MetadataFilterCriteria expected = new MetadataFilterCriteria(
                ChunkSourceType.KNOWLEDGE, List.of("returns"), "policy", null, null, null, null);
        when(searchChunks.embeddingModel()).thenReturn("bge-m3");
        when(searchChunks.searchHybrid(eq("devolucion"), any(), eq(expected)))
                .thenReturn(Mono.just(HybridSearchOutcome.complete(List.of(new FusedHit<>(CHUNK, 0.03, 1, 1)), 1, 1)));

        webTestClient.get().uri("/api/knowledge/search?query=devolucion&topics=returns&documentType=policy"
                        + "&searchMode=HYBRID")
                .exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.results.length()").isEqualTo(1);
    }

    @Test
    void withoutSearchModeTheAnswerIsTheVectorOneWithoutAnyHybridField() {
        when(searchChunks.embeddingModel()).thenReturn("bge-m3");
        when(searchChunks.search(eq("plazo"), any())).thenReturn(Mono.just(List.of(CHUNK)));

        webTestClient.get().uri("/api/knowledge/search?query=plazo")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.results[0].score").isEqualTo(0.81)
                .jsonPath("$.mode").doesNotExist()
                .jsonPath("$.degraded").doesNotExist()
                .jsonPath("$.vectorCandidates").doesNotExist()
                .jsonPath("$.lexicalCandidates").doesNotExist()
                .jsonPath("$.results[0].fusedScore").doesNotExist()
                .jsonPath("$.results[0].branches").doesNotExist();
        verify(searchChunks, never()).searchHybrid(any(), any(), any());
    }

    @Test
    void anExplicitVectorModeBehavesLikeNoModeAtAll() {
        when(searchChunks.embeddingModel()).thenReturn("bge-m3");
        when(searchChunks.search(eq("plazo"), any())).thenReturn(Mono.just(List.of(CHUNK)));

        webTestClient.get().uri("/api/knowledge/search?query=plazo&searchMode=VECTOR")
                .exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.mode").doesNotExist();
        verify(searchChunks, never()).searchHybrid(any(), any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"hybrid", "Hybrid", "FULLTEXT", "", "HYBRID,VECTOR"})
    void anUnknownModeIsRejectedWith422BeforeAnySearchRuns(String mode) {
        webTestClient.get().uri(uri -> uri.path("/api/knowledge/search")
                        .queryParam("query", "plazo").queryParam("searchMode", mode).build())
                .exchange()
                .expectStatus().isEqualTo(422)
                .expectBody()
                .jsonPath("$.code").isEqualTo("SLHD_RETR_00015");
        verify(searchChunks, never()).searchHybrid(any(), any(), any());
        verify(searchChunks, never()).search(any(), any());
        verify(searchChunks, never()).search(any(), any(), any());
    }

    @Test
    void aFilterOutsideTheAllowListIsRejectedWith422EvenInHybridMode() {
        webTestClient.get().uri("/api/knowledge/search?query=plazo&topics=not-a-topic&searchMode=HYBRID")
                .exchange()
                .expectStatus().isEqualTo(422)
                .expectBody().jsonPath("$.code").isEqualTo("SLHD_RETR_00014");
        verify(searchChunks, never()).searchHybrid(any(), any(), any());
    }

    @Test
    void hybridProductSearchPublishesTheFusedScoreAndTheBranches() {
        when(searchProducts.embeddingModel()).thenReturn("bge-m3");
        when(searchProducts.searchHybrid(eq("perfume 89.90"), any(), eq(MetadataFilterCriteria.defaultProduct())))
                .thenReturn(Mono.just(HybridSearchOutcome.complete(List.of(new FusedHit<>(
                        new ProductSearchResult("prod-07", "Perfume 89.90", 0.4, "perfumaria", "perfumery",
                                new BigDecimal("89.90"), 3, true), 0.0328, 2, 1)), 5, 1)));

        webTestClient.get().uri("/api/knowledge/products/search?query=perfume 89.90&searchMode=HYBRID")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.mode").isEqualTo("HYBRID")
                .jsonPath("$.results[0].productId").isEqualTo("prod-07")
                .jsonPath("$.results[0].fusedScore").isEqualTo(0.0328)
                .jsonPath("$.results[0].branches[0]").isEqualTo("VECTOR")
                .jsonPath("$.results[0].branches[1]").isEqualTo("LEXICAL")
                .jsonPath("$.lexicalCandidates").isEqualTo(1);
    }

    @Test
    void theProductFiltersTravelWithTheHybridSearch() {
        MetadataFilterCriteria expected = new MetadataFilterCriteria(
                ChunkSourceType.PRODUCT, null, null, "perfumaria", null, null, true);
        when(searchProducts.embeddingModel()).thenReturn("bge-m3");
        when(searchProducts.searchHybrid(eq("perfume"), any(), eq(expected)))
                .thenReturn(Mono.just(HybridSearchOutcome.complete(List.of(), 0, 0)));

        webTestClient.get().uri("/api/knowledge/products/search?query=perfume&category=perfumaria&inStock=true"
                        + "&searchMode=HYBRID")
                .exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.results.length()").isEqualTo(0);
    }

    @Test
    void withoutSearchModeTheProductAnswerIsTheVectorOne() {
        when(searchProducts.embeddingModel()).thenReturn("bge-m3");
        when(searchProducts.search(eq("perfume"), any())).thenReturn(Mono.just(List.of(
                new ProductSearchResult("prod-07", "Perfume", 0.4, "perfumaria", "perfumery",
                        new BigDecimal("89.90"), 3, true))));

        webTestClient.get().uri("/api/knowledge/products/search?query=perfume")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.mode").doesNotExist()
                .jsonPath("$.results[0].fusedScore").doesNotExist()
                .jsonPath("$.results[0].branches").doesNotExist();
    }

    @Test
    void anUnknownModeOnTheProductSearchIsRejectedWith422() {
        webTestClient.get().uri("/api/knowledge/products/search?query=perfume&searchMode=lexical")
                .exchange()
                .expectStatus().isEqualTo(422)
                .expectBody().jsonPath("$.code").isEqualTo("SLHD_RETR_00015");
        verify(searchProducts, never()).searchHybrid(any(), any(), any());
    }
}
