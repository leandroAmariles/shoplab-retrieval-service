package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.DocumentSummary;
import com.shoplab.retrieval.domain.model.EmbeddedProductChunk;
import com.shoplab.retrieval.domain.model.ParsedChunk;
import com.shoplab.retrieval.domain.model.ParsedDocument;
import com.shoplab.retrieval.domain.model.ProductChunkData;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.DocumentFormat;
import com.shoplab.retrieval.domain.model.enums.IndexScope;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.PostgresTest;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies strict isolation between KNOWLEDGE and PRODUCT chunks, GIN filtering, and partial HNSW plans. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"shoplab.retrieval.embedding.auto-index=false", "shoplab.persistence.mode=jdbc"})
@PostgresTest
class JdbcCatalogChunkStoreAdapterTests {

    private static final String MODEL = "bge-m3";

    @Autowired
    private JdbcCatalogChunkStoreAdapter catalogStore;

    @Autowired
    private JdbcKnowledgeBaseAdapter knowledgeBase;

    @Autowired
    private JdbcEmbeddingStoreAdapter embeddingStore;

    @Autowired
    private JdbcKnowledgeVectorSearchAdapter knowledgeSearch;

    @Autowired
    private JdbcProductVectorSearchAdapter productSearch;

    @Autowired
    private JdbcDocumentCatalogAdapter documentCatalog;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @AfterEach
    void cleanup() {
        jdbc.update("DELETE FROM retrieval.chunk WHERE source_type = 'PRODUCT'");
        jdbc.update("DELETE FROM retrieval.document WHERE source LIKE 'iso-test/%'");
        jdbc.update("DELETE FROM retrieval.catalog_sync_run");
        jdbc.execute("VACUUM retrieval.chunk");
    }

    @Test
    void isolatesKnowledgeSearchAndAdminDocumentListFromCatalogProducts() {
        knowledgeBase.replaceDocument(new ParsedDocument("iso-test/returns.md", "Devoluciones",
                DocumentFormat.MARKDOWN, List.of(new ParsedChunk(0, "Plazo de devolucion 30 dias", "Plazos"))))
                .block();
        var pending = embeddingStore.findDocuments(IndexScope.PENDING, MODEL)
                .filter(d -> d.source().equals("iso-test/returns.md"))
                .blockFirst();
        assertThat(pending).isNotNull();
        embeddingStore.saveEmbeddings(pending, List.of(new com.shoplab.retrieval.domain.model.ChunkEmbedding(
                pending.chunks().get(0).chunkId(),
                DeterministicEmbeddingPort.vectorFor("Plazo de devolucion 30 dias"))), MODEL).block();

        UUID catalogDocId = catalogStore.findCatalogDocumentId().block();
        UUID runId = UUID.randomUUID();
        ProductChunkData shoe = new ProductChunkData(
                "prod-shoe-1",
                "Calzado zapatillas deportivas",
                "{\"source_type\":\"product\",\"product_id\":\"prod-shoe-1\",\"category\":\"fashion_calcados\","
                        + "\"category_en\":\"fashion_shoes\",\"reference_price\":99.90,\"stock\":12,\"in_stock\":true}",
                "hash-1");
        catalogStore.upsertProductChunks(catalogDocId, List.of(new EmbeddedProductChunk(
                shoe, DeterministicEmbeddingPort.vectorFor("Calzado zapatillas deportivas"))), MODEL, runId).block();

        List<SearchResult> kbResults = knowledgeSearch.search(
                DeterministicEmbeddingPort.vectorFor("Calzado zapatillas deportivas"), MODEL, 5).block();
        assertThat(kbResults).extracting(SearchResult::source)
                .contains("iso-test/returns.md")
                .doesNotContain("catalog:olist");

        List<ProductSearchResult> productResults = productSearch.searchProducts(
                DeterministicEmbeddingPort.vectorFor("Plazo de devolucion 30 dias"), MODEL, 5).block();
        assertThat(productResults).extracting(ProductSearchResult::productId).containsExactly("prod-shoe-1");

        List<DocumentSummary> listed = documentCatalog.listDocuments().collectList().block();
        assertThat(listed).extracting(DocumentSummary::name).doesNotContain("catalog:olist");
    }

    @Test
    void supportsJsonbGinContainmentQueriesAndUsesPartialHnswIndexes() {
        UUID catalogDocId = catalogStore.findCatalogDocumentId().block();
        UUID runId = UUID.randomUUID();
        ProductChunkData item = new ProductChunkData(
                "prod-gin-1",
                "Zapatillas impermeables para lluvia",
                "{\"source_type\":\"product\",\"product_id\":\"prod-gin-1\",\"category\":\"fashion_calcados\","
                        + "\"category_en\":\"fashion_shoes\",\"reference_price\":149.50,\"stock\":8,\"in_stock\":true}",
                "hash-gin");
        catalogStore.upsertProductChunks(catalogDocId, List.of(new EmbeddedProductChunk(
                item, DeterministicEmbeddingPort.vectorFor("Zapatillas impermeables para lluvia"))), MODEL, runId)
                .block();
        jdbc.execute("ANALYZE retrieval.chunk");

        List<String> ginMatches = jdbc.queryForList("""
                SELECT external_id FROM retrieval.chunk
                WHERE metadata @> '{"source_type":"product","category":"fashion_calcados","in_stock":true}'::jsonb
                """, String.class);
        assertThat(ginMatches).containsExactly("prod-gin-1");

        String queryVec = VectorLiteral.of(DeterministicEmbeddingPort.vectorFor("Zapatillas impermeables para lluvia"));
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            jdbc.execute("SET LOCAL enable_seqscan = off");
            String productPlan = String.join("\n", jdbc.queryForList(
                    "EXPLAIN SELECT external_id FROM retrieval.chunk WHERE source_type = 'PRODUCT' "
                            + "AND embedding IS NOT NULL ORDER BY embedding <=> '" + queryVec
                            + "'::public.vector LIMIT 5",
                    String.class));
            assertThat(productPlan).contains("chunk_product_embedding_hnsw_idx");
        });
    }
}
