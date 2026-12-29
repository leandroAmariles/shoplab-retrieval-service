package com.shoplab.retrieval;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.shoplab.retrieval.application.port.in.GetCatalogSyncStatusServicePort;
import com.shoplab.retrieval.application.port.in.IndexDocumentsServicePort;
import com.shoplab.retrieval.application.port.in.IngestDocumentServicePort;
import com.shoplab.retrieval.application.port.in.ListDocumentsServicePort;
import com.shoplab.retrieval.application.port.in.SearchChunksServicePort;
import com.shoplab.retrieval.application.port.in.SearchProductsServicePort;
import com.shoplab.retrieval.application.port.in.SyncCatalogServicePort;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.DocumentSummary;
import com.shoplab.retrieval.domain.model.IngestDocumentCommand;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.PostgresTest;
import com.shoplab.retrieval.support.SharedPostgres;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import reactor.core.publisher.Flux;

/**
 * End-to-end deterministic integration test for LAB-34: paginated HTTP sync from catalog-service (WireMock),
 * idempotent re-sync, mid-run failure protection, semantic search, knowledge isolation, and model change reindex.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "shoplab.retrieval.catalog.page-size=2",
        "shoplab.retrieval.catalog.embedding-batch-size=2",
        "shoplab.retrieval.catalog.max-retries=0",
        "shoplab.retrieval.embedding.auto-index=false"
})
@PostgresTest
@Import(CatalogFlowIntegrationTests.EmbeddingDouble.class)
class CatalogFlowIntegrationTests {

    private static final String MODEL_A = "bge-m3";
    private static final String MODEL_B = "bge-m3-v2";

    @TestConfiguration
    static class EmbeddingDouble {

        @Bean
        @Primary
        DeterministicEmbeddingPort deterministicEmbeddingPort() {
            return new DeterministicEmbeddingPort(MODEL_A);
        }
    }

    @RegisterExtension
    static WireMockExtension mockServers = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort().gzipDisabled(true)).build();

    @DynamicPropertySource
    static void urls(DynamicPropertyRegistry registry) {
        registry.add("shoplab.retrieval.catalog.base-url", mockServers::baseUrl);
        registry.add("shoplab.retrieval.ingest.base-url", mockServers::baseUrl);
    }

    @Autowired
    private SyncCatalogServicePort syncCatalog;

    @Autowired
    private GetCatalogSyncStatusServicePort syncStatus;

    @Autowired
    private SearchProductsServicePort productSearch;

    @Autowired
    private IngestDocumentServicePort documentIngest;

    @Autowired
    private IndexDocumentsServicePort documentIndex;

    @Autowired
    private SearchChunksServicePort knowledgeSearch;

    @Autowired
    private ListDocumentsServicePort listDocuments;

    @Autowired
    private DeterministicEmbeddingPort embedding;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @BeforeEach
    void reset() {
        embedding.useModel(MODEL_A);
        embedding.recover();
        embedding.resetCounters();
    }

    @AfterEach
    void cleanup() {
        jdbc.update("DELETE FROM retrieval.chunk WHERE source_type = 'PRODUCT'");
        jdbc.update("DELETE FROM retrieval.document WHERE source LIKE 'catalog-flow-%'");
        jdbc.update("DELETE FROM retrieval.catalog_sync_run");
        jdbc.update("DELETE FROM retrieval.indexing_lock");
        jdbc.execute("VACUUM retrieval.chunk");
    }

    private CatalogSyncStatus runAndAwaitSync(boolean force, Integer maxProducts) {
        CatalogSyncStatus started = syncCatalog.triggerSync(new CatalogSyncCommand(force, maxProducts)).block();
        assertThat(started).isNotNull();
        return Flux.interval(Duration.ofMillis(25))
                .flatMap(tick -> syncStatus.getStatus())
                .filter(status -> status.runId() != null
                        && status.runId().equals(started.runId())
                        && status.status() != CatalogSyncState.RUNNING)
                .next()
                .timeout(Duration.ofSeconds(15))
                .block();
    }

    private static void stubCatalogPages() {
        mockServers.stubFor(get(urlPathEqualTo("/api/catalog/products"))
                .withQueryParam("page", equalTo("0"))
                .withQueryParam("size", equalTo("2"))
                .willReturn(aResponse().withHeader("Content-Type", "application/json").withBody("""
                        {
                          "content": [
                            {"productId":"shoe-01","categoryName":"fashion_calcados",
                             "categoryNameEn":"fashion_shoes","referencePrice":129.90,"stock":15},
                            {"productId":"watch-01","categoryName":"relogios_presentes",
                             "categoryNameEn":"watches_gifts","referencePrice":249.00,"stock":4}
                          ],
                          "page":0,"size":2,"totalElements":3,"totalPages":2,"last":false
                        }
                        """)));
        mockServers.stubFor(get(urlPathEqualTo("/api/catalog/products"))
                .withQueryParam("page", equalTo("1"))
                .withQueryParam("size", equalTo("2"))
                .willReturn(aResponse().withHeader("Content-Type", "application/json").withBody("""
                        {
                          "content": [
                            {"productId":"perfume-01","categoryName":"perfumaria",
                             "categoryNameEn":"perfumery","referencePrice":89.50,"stock":0}
                          ],
                          "page":1,"size":2,"totalElements":3,"totalPages":2,"last":true
                        }
                        """)));
    }

    @Test
    void fullCatalogSyncSearchIdempotenceFailureProtectionIsolationAndModelChange() {
        stubCatalogPages();
        mockServers.stubFor(com.github.tomakehurst.wiremock.client.WireMock.post(urlPathEqualTo("/ingest"))
                .willReturn(aResponse().withHeader("Content-Type", "application/json").withBody("""
                        {"document":{"name":"catalog-flow-policy.md","title":"Devoluciones","format":"markdown"},
                         "chunks":[{"text":"El plazo de devolucion es de 30 dias.","metadata":{"document":
                         "catalog-flow-policy.md","section":"Plazos","position":0}}]}
                        """)));

        documentIngest.ingest(new IngestDocumentCommand("catalog-flow-policy.md",
                "# Devoluciones\n\n30 dias".getBytes(StandardCharsets.UTF_8), "req-kb")).block();
        documentIndex.indexPending(false).block();

        CatalogSyncStatus first = runAndAwaitSync(false, null);
        assertThat(first.status()).isEqualTo(CatalogSyncState.COMPLETED);
        assertThat(first.productsRead()).isEqualTo(3);
        assertThat(first.indexedCount()).isEqualTo(3);
        assertThat(first.unchangedCount()).isZero();

        List<ProductSearchResult> hits = productSearch.search(
                "Producto de catálogo. Categoría: Calzado y moda: zapatos, zapatillas, deportivas, botas y "
                        + "calzado urbano o para lluvia | fashion shoes | fashion calcados. Precio de referencia: "
                        + "129.90 BRL. Disponibilidad: en stock (15 unidades).", 5).block();
        assertThat(hits).isNotEmpty();
        assertThat(hits.get(0).productId()).isEqualTo("shoe-01");
        assertThat(hits.get(0).category()).isEqualTo("fashion_calcados");

        embedding.resetCounters();
        CatalogSyncStatus second = runAndAwaitSync(false, null);
        assertThat(second.status()).isEqualTo(CatalogSyncState.COMPLETED);
        assertThat(second.indexedCount()).isZero();
        assertThat(second.unchangedCount()).isEqualTo(3);
        assertThat(embedding.textsEmbedded()).isZero();

        mockServers.stubFor(get(urlPathEqualTo("/api/catalog/products"))
                .withQueryParam("page", equalTo("1"))
                .withQueryParam("size", equalTo("2"))
                .willReturn(aResponse().withStatus(503)));

        CatalogSyncStatus failed = runAndAwaitSync(false, null);
        assertThat(failed.status()).isEqualTo(CatalogSyncState.FAILED);
        assertThat(failed.errorCode()).isEqualTo("SLHD_RETR_00011");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk WHERE source_type = 'PRODUCT'",
                Integer.class)).isEqualTo(3);

        List<SearchResult> kbResults = knowledgeSearch.search("El plazo de devolucion es de 30 dias.", 5).block();
        assertThat(kbResults).extracting(SearchResult::source).containsExactly("catalog-flow-policy.md");

        List<DocumentSummary> docs = listDocuments.list().collectList().block();
        assertThat(docs).extracting(DocumentSummary::name).doesNotContain("catalog:olist");

        stubCatalogPages();
        embedding.useModel(MODEL_B);
        assertThat(productSearch.search("zapatillas", 5).block()).isEmpty();

        CatalogSyncStatus reindexed = runAndAwaitSync(false, null);
        assertThat(reindexed.status()).isEqualTo(CatalogSyncState.COMPLETED);
        assertThat(reindexed.embeddingModel()).isEqualTo(MODEL_B);
        assertThat(reindexed.indexedCount()).isEqualTo(3);
        assertThat(jdbc.queryForObject("SELECT count(DISTINCT embedding_model) FROM retrieval.chunk "
                + "WHERE source_type = 'PRODUCT'", Integer.class)).isEqualTo(1);
    }
}
