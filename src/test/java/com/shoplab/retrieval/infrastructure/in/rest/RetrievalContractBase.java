package com.shoplab.retrieval.infrastructure.in.rest;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;

import com.shoplab.retrieval.application.port.in.GetCatalogSyncStatusServicePort;
import com.shoplab.retrieval.application.port.in.SearchChunksServicePort;
import com.shoplab.retrieval.application.port.in.SearchProductsServicePort;
import com.shoplab.retrieval.application.port.in.SyncCatalogServicePort;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.in.rest.handler.GlobalExceptionHandler;
import io.restassured.module.webtestclient.RestAssuredWebTestClient;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

/** Base class for Spring Cloud Contract verification of {@code retrieval} HTTP endpoints. */
public abstract class RetrievalContractBase {

    @BeforeEach
    void setup() {
        SearchChunksServicePort searchPort = mock(SearchChunksServicePort.class);
        lenient().when(searchPort.embeddingModel()).thenReturn("bge-m3");
        lenient().when(searchPort.search(eq("politicas de devolucion"), eq(5)))
                .thenReturn(Mono.just(List.of(new SearchResult(
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        "returns-policy.md",
                        "Política de devoluciones",
                        "Plazos",
                        0,
                        "El plazo estándar de devolución es de 30 días naturales desde la entrega.",
                        0.91))));
        lenient().when(searchPort.search(eq("consulta sin coincidencias"), eq(5)))
                .thenReturn(Mono.just(List.of()));
        lenient().when(searchPort.search(eq("   "), any()))
                .thenReturn(Mono.error(ExceptionUtil.business(ResponseCodeEnum.SEARCH_QUERY_INVALID)));

        SearchProductsServicePort productSearchPort = mock(SearchProductsServicePort.class);
        lenient().when(productSearchPort.embeddingModel()).thenReturn("bge-m3");
        lenient().when(productSearchPort.search(eq("zapatillas para lluvia"), eq(5)))
                .thenReturn(Mono.just(List.of(new ProductSearchResult(
                        "1e9e8ef04dbcff4541ed26657ea517e5",
                        "Producto de catálogo. Categoría: Calzado y zapatillas.",
                        0.87,
                        "fashion_calcados",
                        "fashion_shoes",
                        new BigDecimal("129.90"),
                        42,
                        true))));
        lenient().when(productSearchPort.search(eq("   "), any()))
                .thenReturn(Mono.error(ExceptionUtil.business(ResponseCodeEnum.SEARCH_QUERY_INVALID)));

        SyncCatalogServicePort syncPort = mock(SyncCatalogServicePort.class);
        lenient().when(syncPort.triggerSync(eq(new CatalogSyncCommand(false, 200))))
                .thenReturn(Mono.just(new CatalogSyncStatus(
                        UUID.fromString("11111111-2222-4333-8444-555555555555"),
                        CatalogSyncState.RUNNING,
                        "bge-m3",
                        false,
                        200,
                        0,
                        0,
                        0,
                        0,
                        0,
                        null,
                        null,
                        Instant.now(),
                        null)));

        GetCatalogSyncStatusServicePort statusPort = mock(GetCatalogSyncStatusServicePort.class);
        lenient().when(statusPort.getStatus()).thenReturn(Mono.just(CatalogSyncStatus.idle("bge-m3")));

        KnowledgeSearchController knowledgeController = new KnowledgeSearchController(searchPort);
        CatalogSearchController catalogController = new CatalogSearchController(
                productSearchPort, syncPort, statusPort);
        WebTestClient client = WebTestClient.bindToController(knowledgeController, catalogController)
                .controllerAdvice(new GlobalExceptionHandler())
                .build();
        RestAssuredWebTestClient.webTestClient(client);
    }
}
