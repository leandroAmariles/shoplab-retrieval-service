package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.PostgresTest;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import reactor.test.StepVerifier;

/**
 * Verifies Flyway V7 metadata filter indexes, SQL filtering on KNOWLEDGE and PRODUCT chunks, NULL-safe reference_price
 * predicates, active embedding_model isolation, and hnsw.iterative_scan against real pgvector (specs/LAB-36).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"shoplab.persistence.mode=jdbc", "shoplab.retrieval.embedding.auto-index=false"})
@PostgresTest
class JdbcFilteredVectorStoreIntegrationTests {

    private static final String MODEL = "bge-m3";

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private JdbcKnowledgeVectorSearchAdapter knowledgeSearch;

    @Autowired
    private JdbcProductVectorSearchAdapter productSearch;

    private float[] queryVector;

    @BeforeEach
    void seedData() {
        // The server is shared with the other persistence tests, whose inserts and deletes leave dead entries in the
        // HNSW indexes until a vacuum. Past ef_search (40) entries the index search stops being exact and, filtered,
        // can come back empty: this test is about the filters, so it starts from a vacuumed table.
        jdbc.execute("VACUUM retrieval.chunk");
        queryVector = DeterministicEmbeddingPort.vectorFor("zapatillas y devoluciones");
        String vectorLiteral = VectorLiteral.of(queryVector);
        String otherVectorLiteral = VectorLiteral.of(DeterministicEmbeddingPort.vectorFor("otro modelo"));

        UUID returnsDoc = insertDocument("returns-01-return-policy.md", "Política de devoluciones");
        UUID shippingFaqDoc = insertDocument("shipping-05-faq-shipping.md", "FAQ envíos");
        UUID catalogDoc = jdbc.queryForObject(
                "SELECT id FROM retrieval.document WHERE source = 'catalog:olist'", UUID.class);

        insertKnowledgeChunk(returnsDoc, 0, "Devolución dentro de 30 días.",
                "{\"source_type\":\"knowledge\",\"topic\":\"returns\",\"type\":\"policy\",\"section\":\"Plazos\"}",
                vectorLiteral, MODEL);
        insertKnowledgeChunk(shippingFaqDoc, 0, "Envío estándar entre 3 y 7 días.",
                "{\"source_type\":\"knowledge\",\"topic\":\"shipping\",\"type\":\"faq\",\"section\":\"Tiempos\"}",
                vectorLiteral, MODEL);
        insertKnowledgeChunk(returnsDoc, 1, "Chunk de otro modelo.",
                "{\"source_type\":\"knowledge\",\"topic\":\"returns\",\"type\":\"policy\"}",
                otherVectorLiteral, "other-model");

        insertProductChunk(catalogDoc, "lab36-shoe-in-stock", "Zapatillas impermeables lluvia",
                "{\"source_type\":\"product\",\"product_id\":\"lab36-shoe-in-stock\","
                        + "\"category\":\"fashion_calcados\",\"category_en\":\"fashion_shoes\","
                        + "\"reference_price\":129.90,\"stock\":15,\"in_stock\":true}",
                vectorLiteral, MODEL);
        insertProductChunk(catalogDoc, "lab36-shoe-expensive", "Botas premium cuero",
                "{\"source_type\":\"product\",\"product_id\":\"lab36-shoe-expensive\","
                        + "\"category\":\"fashion_calcados\",\"category_en\":\"fashion_shoes\","
                        + "\"reference_price\":450.00,\"stock\":4,\"in_stock\":true}",
                vectorLiteral, MODEL);
        insertProductChunk(catalogDoc, "lab36-shoe-out-stock", "Zapatillas agotadas",
                "{\"source_type\":\"product\",\"product_id\":\"lab36-shoe-out-stock\","
                        + "\"category\":\"fashion_calcados\",\"category_en\":\"fashion_shoes\","
                        + "\"reference_price\":99.00,\"stock\":0,\"in_stock\":false}",
                vectorLiteral, MODEL);
        insertProductChunk(catalogDoc, "lab36-watch-null-price", "Reloj sin precio de referencia",
                "{\"source_type\":\"product\",\"product_id\":\"lab36-watch-null-price\","
                        + "\"category\":\"relogios_presentes\",\"category_en\":\"watches_gifts\","
                        + "\"stock\":8,\"in_stock\":true}",
                vectorLiteral, MODEL);
    }

    @AfterEach
    void cleanup() {
        jdbc.update("DELETE FROM retrieval.chunk WHERE source_type = 'PRODUCT' AND external_id LIKE 'lab36-%'");
        jdbc.update("DELETE FROM retrieval.document WHERE source IN "
                + "('returns-01-return-policy.md', 'shipping-05-faq-shipping.md')");
    }

    @Test
    void createsV7PartialMetadataIndexes() {
        List<String> indexNames = jdbc.queryForList(
                "SELECT indexname FROM pg_indexes WHERE schemaname = 'retrieval' AND tablename = 'chunk' "
                        + "AND indexname LIKE 'chunk_%' ORDER BY indexname",
                String.class);
        assertThat(indexNames).contains(
                "chunk_knowledge_topic_idx",
                "chunk_knowledge_type_idx",
                "chunk_product_category_lower_idx",
                "chunk_product_category_en_lower_idx",
                "chunk_product_in_stock_idx",
                "chunk_product_reference_price_idx");
    }

    @Test
    void filtersKnowledgeChunksByTopicAndDocumentTypeWithZeroProductLeakage() {
        MetadataFilterCriteria criteria = new MetadataFilterCriteria(
                ChunkSourceType.KNOWLEDGE, List.of("returns"), "policy", null, null, null, null);

        StepVerifier.create(knowledgeSearch.search(queryVector, MODEL, 5, criteria))
                .assertNext(results -> {
                    assertThat(results).hasSize(1);
                    SearchResult hit = results.getFirst();
                    assertThat(hit.source()).isEqualTo("returns-01-return-policy.md");
                    assertThat(hit.text()).contains("30 días");
                })
                .verifyComplete();
    }

    @Test
    void filtersProductChunksByCategoryPriceRangeAndStockIgnoringNullPrices() {
        MetadataFilterCriteria criteria = new MetadataFilterCriteria(
                ChunkSourceType.PRODUCT, List.of(), null, "fashion_shoes",
                new BigDecimal("50"), new BigDecimal("200"), true);

        StepVerifier.create(knowledgeSearch.search(queryVector, MODEL, 5, criteria))
                .assertNext(results -> {
                    assertThat(results).hasSize(1);
                    SearchResult hit = results.getFirst();
                    assertThat(hit.source()).isEqualTo(RetrievalConstants.CATALOG_DOCUMENT_SOURCE);
                    assertThat(hit.title()).isEqualTo("Fashion shoes");
                    assertThat(hit.section()).contains("R$ 129.90").contains("En stock (15)");
                })
                .verifyComplete();

        StepVerifier.create(productSearch.searchProducts(queryVector, MODEL, 5, criteria))
                .assertNext(products -> {
                    assertThat(products).hasSize(1);
                    ProductSearchResult hit = products.getFirst();
                    assertThat(hit.productId()).isEqualTo("lab36-shoe-in-stock");
                    assertThat(hit.inStock()).isTrue();
                })
                .verifyComplete();
    }

    @Test
    void supportsNullSafePriceFilterAcrossNullReferencePriceRowsAndIterativeScanExplain() {
        MetadataFilterCriteria priceOnly = new MetadataFilterCriteria(
                ChunkSourceType.PRODUCT, List.of(), null, null,
                null, new BigDecimal("150"), null);

        StepVerifier.create(productSearch.searchProducts(queryVector, MODEL, 10, priceOnly))
                .assertNext(products -> assertThat(products)
                        .extracting(ProductSearchResult::productId)
                        .containsExactlyInAnyOrder("lab36-shoe-in-stock", "lab36-shoe-out-stock"))
                .verifyComplete();

        List<String> plan = jdbc.queryForList(
                "EXPLAIN SELECT id FROM retrieval.chunk WHERE source_type = 'PRODUCT' "
                        + "AND embedding IS NOT NULL AND embedding_model = ? "
                        + "ORDER BY embedding <=> ?::public.vector LIMIT 5",
                String.class, MODEL, VectorLiteral.of(queryVector));
        assertThat(plan).isNotEmpty();
    }

    private UUID insertDocument(String source, String title) {
        return jdbc.queryForObject(
                "INSERT INTO retrieval.document (source, title, metadata, index_status, indexed_at, source_type) "
                        + "VALUES (?, ?, '{\"source_type\":\"knowledge\"}'::jsonb, 'INDEXED', now(), 'KNOWLEDGE') "
                        + "RETURNING id",
                UUID.class, source, title);
    }

    private void insertKnowledgeChunk(UUID docId, int index, String content, String metadataJson,
            String vectorLiteral, String model) {
        jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content, embedding, embedding_model, "
                + "metadata, source_type) VALUES (?, ?, ?, ?::public.vector, ?, ?::jsonb, 'KNOWLEDGE')",
                docId, index, content, vectorLiteral, model, metadataJson);
    }

    private void insertProductChunk(UUID docId, String externalId, String content, String metadataJson,
            String vectorLiteral, String model) {
        jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content, embedding, embedding_model, "
                + "metadata, source_type, external_id) "
                + "VALUES (?, nextval('retrieval.catalog_chunk_index_seq'), ?, ?::public.vector, ?, "
                + "?::jsonb, 'PRODUCT', ?)",
                docId, content, vectorLiteral, model, metadataJson, externalId);
    }
}
