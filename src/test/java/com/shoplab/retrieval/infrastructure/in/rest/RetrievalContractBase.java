package com.shoplab.retrieval.infrastructure.in.rest;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;

import com.shoplab.retrieval.application.port.in.GetCatalogSyncStatusServicePort;
import com.shoplab.retrieval.application.port.in.SearchChunksServicePort;
import com.shoplab.retrieval.application.port.in.SearchProductsServicePort;
import com.shoplab.retrieval.application.port.in.SyncCatalogServicePort;
import com.shoplab.retrieval.application.usecase.MetadataFilterValidator;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.FusedHit;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.DegradationReason;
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
        lenient().when(searchPort.search(eq("plazo devolucion"), eq(4),
                        eq(new MetadataFilterCriteria(ChunkSourceType.KNOWLEDGE, List.of("returns"),
                                "policy", null, null, null, null))))
                .thenReturn(Mono.just(List.of(new SearchResult(
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        "returns-01-return-policy.md",
                        "Política de devoluciones",
                        "Plazos",
                        0,
                        "El plazo estándar de devolución es de 30 días naturales desde la entrega.",
                        0.89))));
        lenient().when(searchPort.search(eq("zapatillas lluvia"), eq(5),
                        eq(new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(),
                                null, null, null, new BigDecimal("200"), true))))
                .thenReturn(Mono.just(List.of(new SearchResult(
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        "catalog:olist",
                        "Fashion shoes",
                        "Ref. 1e9e8ef0 · R$ 129.90 · En stock (42)",
                        1042,
                        "Categoría Calzado y moda | fashion shoes. Precio de referencia 129.90 BRL. "
                                + "Disponibilidad en stock (42 unidades).",
                        0.78))));
        lenient().when(searchPort.search(eq("reloj"), eq(5),
                        eq(new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(),
                                null, null, null, new BigDecimal("0.01"), null))))
                .thenReturn(Mono.just(List.of()));

        stubHybridKnowledge(searchPort);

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
        lenient().when(productSearchPort.search(eq("zapatillas para lluvia"), eq(5),
                        eq(new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(),
                                null, "fashion_shoes", null, new BigDecimal("200"), true))))
                .thenReturn(Mono.just(List.of(new ProductSearchResult(
                        "1e9e8ef04dbcff4541ed26657ea517e5",
                        "Producto de catálogo. Categoría Calzado y zapatillas.",
                        0.87,
                        "fashion_calcados",
                        "fashion_shoes",
                        new BigDecimal("129.90"),
                        42,
                        true))));
        lenient().when(productSearchPort.searchHybrid(eq("perfume 89.90"), eq(5),
                        eq(new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(),
                                null, "perfumery", null, null, true))))
                .thenReturn(Mono.just(HybridSearchOutcome.complete(List.of(new FusedHit<>(
                        new ProductSearchResult("prod-07", "Perfume 89.90", 0.4, "perfumaria", "perfumery",
                                new BigDecimal("89.90"), 3, true), 0.0328, 2, 1)), 5, 1)));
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

        MetadataFilterValidator validator = new MetadataFilterValidator();
        KnowledgeSearchController knowledgeController = new KnowledgeSearchController(searchPort, validator);
        CatalogSearchController catalogController = new CatalogSearchController(
                productSearchPort, syncPort, statusPort, validator);
        WebTestClient client = WebTestClient.bindToController(knowledgeController, catalogController)
                .controllerAdvice(new GlobalExceptionHandler())
                .build();
        RestAssuredWebTestClient.webTestClient(client);
    }

    /** The hybrid answers of the contracts of LAB-35: a complete fusion and one degraded to the full-text branch. */
    private static void stubHybridKnowledge(SearchChunksServicePort searchPort) {
        SearchResult boleto = new SearchResult(UUID.randomUUID(), UUID.randomUUID(),
                "payments-03-boleto-and-vouchers.md", "Boleto y vales", "Vencimiento", 1,
                "El boleto vence a los 3 días corridos.", 0.81);
        lenient().when(searchPort.searchHybrid(eq("boleto bancario"), eq(3),
                        eq(MetadataFilterCriteria.defaultKnowledge())))
                .thenReturn(Mono.just(HybridSearchOutcome.complete(
                        List.of(new FusedHit<>(boleto, 0.0327, 1, 2)), 4, 2)));
        SearchResult withoutVector = new SearchResult(boleto.chunkId(), boleto.documentId(),
                boleto.source(), boleto.title(), boleto.section(), boleto.position(), boleto.text(), 0.0);
        lenient().when(searchPort.searchHybrid(eq("boleto vencido"), any(),
                        eq(MetadataFilterCriteria.defaultKnowledge())))
                .thenReturn(Mono.just(HybridSearchOutcome.degraded(
                        List.of(new FusedHit<>(withoutVector, 0.0164, null, 1)),
                        DegradationReason.EMBEDDING_TIMEOUT, 0, 1)));
    }
}
