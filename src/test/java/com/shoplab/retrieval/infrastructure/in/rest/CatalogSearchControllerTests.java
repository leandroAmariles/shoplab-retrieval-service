package com.shoplab.retrieval.infrastructure.in.rest;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import com.shoplab.retrieval.application.port.in.GetCatalogSyncStatusServicePort;
import com.shoplab.retrieval.application.port.in.SearchProductsServicePort;
import com.shoplab.retrieval.application.port.in.SyncCatalogServicePort;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import com.shoplab.retrieval.shared.infrastructure.in.rest.handler.GlobalExceptionHandler;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

@WebFluxTest(CatalogSearchController.class)
@Import({RequestIdFilter.class, GlobalExceptionHandler.class})
class CatalogSearchControllerTests {

    @Autowired
    private WebTestClient webTestClient;

    @MockitoBean
    private SearchProductsServicePort searchProducts;

    @MockitoBean
    private SyncCatalogServicePort syncCatalog;

    @MockitoBean
    private GetCatalogSyncStatusServicePort syncStatus;

    @Test
    void returnsProductSearchResultsWithMetadataAndCorrelationHeader() {
        when(searchProducts.embeddingModel()).thenReturn("bge-m3");
        when(searchProducts.search(eq("zapatillas para lluvia"), eq(5))).thenReturn(Mono.just(List.of(
                new ProductSearchResult("prod-01", "Calzado y zapatillas", 0.87,
                        "fashion_calcados", "fashion_shoes", new BigDecimal("129.90"), 42, true))));

        webTestClient.get().uri(uri -> uri.path("/api/knowledge/products/search")
                        .queryParam("query", "zapatillas para lluvia")
                        .queryParam("limit", 5).build())
                .header("X-Request-Id", "req-lab34-1")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-Request-Id", "req-lab34-1")
                .expectBody()
                .jsonPath("$.model").isEqualTo("bge-m3")
                .jsonPath("$.results[0].productId").isEqualTo("prod-01")
                .jsonPath("$.results[0].category").isEqualTo("fashion_calcados")
                .jsonPath("$.results[0].categoryEn").isEqualTo("fashion_shoes")
                .jsonPath("$.results[0].referencePrice").isEqualTo(129.90)
                .jsonPath("$.results[0].stock").isEqualTo(42)
                .jsonPath("$.results[0].inStock").isEqualTo(true);
    }

    @Test
    void returns422WhenSearchQueryIsBlank() {
        when(searchProducts.search(any(), any()))
                .thenReturn(Mono.error(ExceptionUtil.business(ResponseCodeEnum.SEARCH_QUERY_INVALID)));

        webTestClient.get().uri("/api/knowledge/products/search?query=%20")
                .exchange()
                .expectStatus().isEqualTo(422)
                .expectBody()
                .jsonPath("$.code").isEqualTo("SLHD_RETR_00009");
    }

    @Test
    void triggersSyncAndReturns202Accepted() {
        UUID runId = UUID.randomUUID();
        when(syncCatalog.triggerSync(new CatalogSyncCommand(false, 200)))
                .thenReturn(Mono.just(new CatalogSyncStatus(runId, CatalogSyncState.RUNNING, "bge-m3",
                        false, 200, 0, 0, 0, 0, 0, null, null, Instant.now(), null)));

        webTestClient.post().uri("/api/knowledge/catalog/sync?maxProducts=200")
                .exchange()
                .expectStatus().isAccepted()
                .expectBody()
                .jsonPath("$.runId").isEqualTo(runId.toString())
                .jsonPath("$.status").isEqualTo("RUNNING")
                .jsonPath("$.maxProducts").isEqualTo(200);
    }

    @Test
    void returns409WhenCatalogSyncAlreadyRunning() {
        when(syncCatalog.triggerSync(any()))
                .thenReturn(Mono.error(ExceptionUtil.business(ResponseCodeEnum.CATALOG_SYNC_ALREADY_RUNNING)));

        webTestClient.post().uri("/api/knowledge/catalog/sync")
                .exchange()
                .expectStatus().isEqualTo(409)
                .expectBody()
                .jsonPath("$.code").isEqualTo("SLHD_RETR_00012");
    }

    @Test
    void returnsSyncStatus200() {
        when(syncStatus.getStatus()).thenReturn(Mono.just(CatalogSyncStatus.idle("bge-m3")));

        webTestClient.get().uri("/api/knowledge/catalog/sync/status")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("IDLE")
                .jsonPath("$.embeddingModel").isEqualTo("bge-m3");
    }
}
