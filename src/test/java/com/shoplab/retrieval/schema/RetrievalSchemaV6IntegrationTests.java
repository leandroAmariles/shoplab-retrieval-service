package com.shoplab.retrieval.schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.shoplab.retrieval.support.PostgresTest;
import com.shoplab.retrieval.support.SharedPostgres;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;

/** Verifies Flyway V6 schema additions: source_type isolation, partial HNSW indexes, and catalog_sync_run. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = "shoplab.retrieval.embedding.auto-index=false")
@PostgresTest
class RetrievalSchemaV6IntegrationTests {

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @AfterEach
    void cleanup() {
        jdbc.update("DELETE FROM retrieval.chunk WHERE source_type = 'PRODUCT' AND external_id LIKE 'v6-test-%'");
        jdbc.update("DELETE FROM retrieval.catalog_sync_run");
    }

    @Test
    void createsLogicalCatalogParentDocumentAndSyncRunTable() {
        String sourceType = jdbc.queryForObject(
                "SELECT source_type FROM retrieval.document WHERE source = 'catalog:olist'", String.class);
        assertThat(sourceType).isEqualTo("CATALOG");

        List<String> tables = jdbc.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'retrieval'", String.class);
        assertThat(tables).contains("catalog_sync_run");
    }

    @Test
    void createsSeparatePartialHnswIndexesForKnowledgeAndProductChunks() {
        List<String> indexDefs = jdbc.queryForList(
                "SELECT indexdef FROM pg_indexes WHERE schemaname = 'retrieval' AND tablename = 'chunk' "
                        + "AND indexname IN ('chunk_knowledge_embedding_hnsw_idx', "
                        + "'chunk_product_embedding_hnsw_idx') ORDER BY indexname",
                String.class);

        assertThat(indexDefs).hasSize(2);
        assertThat(indexDefs.get(0)).contains("USING hnsw", "KNOWLEDGE");
        assertThat(indexDefs.get(1)).contains("USING hnsw", "PRODUCT");
    }

    @Test
    void enforcesUniqueExternalIdForProductChunks() {
        UUID catalogDocId = jdbc.queryForObject(
                "SELECT id FROM retrieval.document WHERE source = 'catalog:olist'", UUID.class);
        jdbc.update("""
                INSERT INTO retrieval.chunk (document_id, chunk_index, content, metadata, source_type, external_id)
                VALUES (?, nextval('retrieval.catalog_chunk_index_seq'), 'Calzado', '{"source_type":"product"}'::jsonb,
                        'PRODUCT', 'v6-test-1')
                """, catalogDocId);

        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO retrieval.chunk (document_id, chunk_index, content, metadata, source_type, external_id)
                VALUES (?, nextval('retrieval.catalog_chunk_index_seq'), 'Otro', '{"source_type":"product"}'::jsonb,
                        'PRODUCT', 'v6-test-1')
                """, catalogDocId))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void enforcesTerminalTimestampConstraintOnCatalogSyncRun() {
        UUID runId = UUID.randomUUID();
        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO retrieval.catalog_sync_run (run_id, status, embedding_model)
                VALUES (?, 'COMPLETED', 'bge-m3')
                """, runId))
                .isInstanceOf(DataIntegrityViolationException.class);
    }
}
