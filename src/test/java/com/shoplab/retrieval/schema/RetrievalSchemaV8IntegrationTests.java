package com.shoplab.retrieval.schema;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.support.PostgresTest;
import com.shoplab.retrieval.support.SharedPostgres;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/** Verifies Flyway V8: the side table with the full-text representation of every chunk (specs/LAB-35). */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = "shoplab.retrieval.embedding.auto-index=false")
@PostgresTest
class RetrievalSchemaV8IntegrationTests {

    private static final String CONFIG = "retrieval.shoplab_fts";

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @AfterEach
    void cleanup() {
        jdbc.update("DELETE FROM retrieval.chunk WHERE source_type = 'PRODUCT' AND external_id LIKE 'v8-test-%'");
    }

    @Test
    void createsTheSideTableWithAGinIndex() {
        List<String> indexDefs = jdbc.queryForList(
                "SELECT indexdef FROM pg_indexes WHERE schemaname = 'retrieval' AND tablename = 'chunk_lexical'",
                String.class);

        assertThat(indexDefs).anySatisfy(def -> assertThat(def).contains("USING gin", "content_tsv"));
    }

    @Test
    void doesNotAddColumnsOrIndexesToTheChunkTable() {
        List<String> columns = jdbc.queryForList(
                "SELECT column_name FROM information_schema.columns "
                        + "WHERE table_schema = 'retrieval' AND table_name = 'chunk'", String.class);

        assertThat(columns).doesNotContain("content_tsv");
    }

    @Test
    void anInsertedChunkGetsItsLexicalRepresentationFromTheTrigger() {
        UUID chunkId = insertProduct("v8-test-1", "Zapatillas deportivas para correr");

        String tsv = jdbc.queryForObject("SELECT content_tsv::text FROM retrieval.chunk_lexical WHERE chunk_id = ?",
                String.class, chunkId);

        assertThat(tsv).contains("zapatillas", "deportivas", "correr");
    }

    @Test
    void updatingTheContentRefreshesTheLexicalRepresentation() {
        UUID chunkId = insertProduct("v8-test-2", "Zapatillas deportivas");

        jdbc.update("UPDATE retrieval.chunk SET content = 'Sandalias de cuero' WHERE id = ?", chunkId);

        String tsv = jdbc.queryForObject("SELECT content_tsv::text FROM retrieval.chunk_lexical WHERE chunk_id = ?",
                String.class, chunkId);
        assertThat(tsv).contains("sandalias", "cuero").doesNotContain("zapatillas");
    }

    @Test
    void deletingTheChunkRemovesItsLexicalRepresentation() {
        UUID chunkId = insertProduct("v8-test-3", "Mochila escolar");

        jdbc.update("DELETE FROM retrieval.chunk WHERE id = ?", chunkId);

        Integer remaining = jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk_lexical WHERE chunk_id = ?",
                Integer.class, chunkId);
        assertThat(remaining).isZero();
    }

    @Test
    void everyExistingChunkHasALexicalRepresentation() {
        Integer missing = jdbc.queryForObject("""
                SELECT count(*) FROM retrieval.chunk c
                WHERE NOT EXISTS (SELECT 1 FROM retrieval.chunk_lexical l WHERE l.chunk_id = c.id)
                """, Integer.class);

        assertThat(missing).isZero();
    }

    @Test
    void foldsAccentsAndCaseSoQueryAndTextMeet() {
        assertThat(jdbc.queryForObject("SELECT retrieval.lexical_normalize('DEVOLUCIÓN de Açúcar y Niño')",
                String.class)).isEqualTo("DEVOLUCION de Acucar y Nino");

        Boolean matches = jdbc.queryForObject(
                "SELECT to_tsvector('" + CONFIG + "'::regconfig, retrieval.lexical_normalize('Política de devolución'))"
                        + " @@ to_tsquery('" + CONFIG + "'::regconfig, retrieval.lexical_normalize('DEVOLUCION'))",
                Boolean.class);
        assertThat(matches).isTrue();
    }

    @Test
    void keepsNumbersAndDropsSpanishStopWords() {
        String tsv = jdbc.queryForObject("SELECT to_tsvector('" + CONFIG + "'::regconfig, "
                + "'devolucion de 30 dias para el pedido 99.90')::text", String.class);

        assertThat(tsv).contains("'30'", "'devolucion'", "'dias'").doesNotContain("'de'", "'el'", "'para'");
    }

    private UUID insertProduct(String externalId, String content) {
        UUID catalogDocId = jdbc.queryForObject(
                "SELECT id FROM retrieval.document WHERE source = 'catalog:olist'", UUID.class);
        return jdbc.queryForObject("""
                INSERT INTO retrieval.chunk (document_id, chunk_index, content, metadata, source_type, external_id)
                VALUES (?, nextval('retrieval.catalog_chunk_index_seq'), ?, '{"source_type":"product"}'::jsonb,
                        'PRODUCT', ?)
                RETURNING id
                """, UUID.class, catalogDocId, content, externalId);
    }
}
