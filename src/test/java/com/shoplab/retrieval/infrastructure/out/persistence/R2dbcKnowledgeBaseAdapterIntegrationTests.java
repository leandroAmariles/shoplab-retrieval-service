package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.IngestedDocument;
import com.shoplab.retrieval.domain.model.ParsedChunk;
import com.shoplab.retrieval.domain.model.ParsedDocument;
import com.shoplab.retrieval.domain.model.enums.DocumentFormat;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import io.r2dbc.spi.ConnectionFactories;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.test.StepVerifier;

/**
 * The registration of documents over R2DBC (specs/LAB-138, US1): the chunks of a document are stored without vector in
 * one transaction, with the same metadata that JDBC wrote, also when the name has no topic or a chunk has no section.
 */
class R2dbcKnowledgeBaseAdapterIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final String SUFFIX = "-r2dbc-kb-test.md";

    @Autowired
    private R2dbcKnowledgeBaseAdapter adapter;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @AfterEach
    void removeTestDocuments() {
        jdbc.update("DELETE FROM retrieval.document WHERE source LIKE ?", "%" + SUFFIX);
    }

    private static ParsedDocument document(String name, ParsedChunk... chunks) {
        return new ParsedDocument(name, "Titulo " + name, DocumentFormat.MARKDOWN, List.of(chunks));
    }

    private String metadataOf(UUID documentId, int position) {
        return jdbc.queryForObject("SELECT metadata::text FROM retrieval.chunk WHERE document_id = ? "
                + "AND chunk_index = ?", String.class, documentId, position);
    }

    private boolean sameJson(String actual, String expected) {
        return Boolean.TRUE.equals(jdbc.queryForObject("SELECT ?::jsonb = ?::jsonb", Boolean.class, actual, expected));
    }

    @Test
    void storesADocumentWithTheTopicOfItsNameLeavingItPendingWithoutVectors() {
        ParsedDocument parsed = document("shipping-faq" + SUFFIX, new ParsedChunk(0, "uno", "Envios > Plazos"),
                new ParsedChunk(1, "dos", "Envios"));

        IngestedDocument stored = adapter.replaceDocument(parsed).block(TIMEOUT);

        assertThat(stored.replaced()).isFalse();
        assertThat(stored.chunkCount()).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT index_status || '|' || coalesce(index_error, '-') || '|' "
                + "|| (indexed_at IS NULL) FROM retrieval.document WHERE id = ?", String.class, stored.documentId()))
                .isEqualTo("PENDING|-|true");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk WHERE document_id = ? "
                + "AND embedding IS NULL AND source_type = 'KNOWLEDGE'", Integer.class, stored.documentId()))
                .isEqualTo(2);
        assertThat(sameJson(metadataOf(stored.documentId(), 0), """
                {"source_type": "knowledge", "document": "shipping-faq%s", "section": "Envios > Plazos",
                 "position": 0, "topic": "shipping", "type": "faq"}""".formatted(SUFFIX))).isTrue();
    }

    @Test
    void aDocumentWithoutTopicAndAChunkWithoutSectionStoreLikeJdbcDid() {
        ParsedDocument parsed = document("test/manual-interno" + SUFFIX, new ParsedChunk(0, "sin seccion", null),
                new ParsedChunk(1, "con seccion", "Parte"));

        IngestedDocument stored = adapter.replaceDocument(parsed).block(TIMEOUT);

        // Neither topic, type nor section: jsonb_strip_nulls leaves them out, as it did with JDBC.
        assertThat(sameJson(metadataOf(stored.documentId(), 0), """
                {"source_type": "knowledge", "document": "test/manual-interno%s", "position": 0}"""
                .formatted(SUFFIX))).isTrue();
        assertThat(sameJson(metadataOf(stored.documentId(), 1), """
                {"source_type": "knowledge", "document": "test/manual-interno%s", "section": "Parte",
                 "position": 1}""".formatted(SUFFIX))).isTrue();
    }

    @Test
    void storingAgainReplacesTheChunksAndReturnsTheDocumentToPending() {
        IngestedDocument first = adapter.replaceDocument(document("returns-policy" + SUFFIX,
                new ParsedChunk(0, "viejo", "A"), new ParsedChunk(1, "viejo 2", "B"))).block(TIMEOUT);
        jdbc.update("UPDATE retrieval.document SET index_status = 'INDEXED', "
                + "indexed_at = now() WHERE id = ?", first.documentId());
        Object before = jdbc.queryForObject("SELECT updated_at FROM retrieval.document WHERE id = ?",
                java.sql.Timestamp.class, first.documentId());

        IngestedDocument second = adapter.replaceDocument(document("returns-policy" + SUFFIX,
                new ParsedChunk(0, "nuevo", "C"))).block(TIMEOUT);

        assertThat(second.replaced()).isTrue();
        assertThat(second.documentId()).isEqualTo(first.documentId());
        assertThat(jdbc.queryForObject("SELECT index_status || '|' || coalesce(index_error, '-') || '|' "
                + "|| (indexed_at IS NULL) FROM retrieval.document WHERE id = ?", String.class, first.documentId()))
                .isEqualTo("PENDING|-|true");
        assertThat(jdbc.queryForList("SELECT content FROM retrieval.chunk WHERE document_id = ?", String.class,
                first.documentId())).containsExactly("nuevo");
        assertThat(jdbc.queryForObject("SELECT updated_at FROM retrieval.document WHERE id = ?",
                java.sql.Timestamp.class, first.documentId())).isNotEqualTo(before);
    }

    @Test
    void aDocumentWithMoreChunksThanTheBatchIsStoredWholeAndInOrder() {
        List<ParsedChunk> chunks = new ArrayList<>();
        for (int position = 0; position < 620; position++) {
            chunks.add(new ParsedChunk(position, "fragmento " + position, "S" + (position % 7)));
        }

        IngestedDocument stored = adapter.replaceDocument(new ParsedDocument("big" + SUFFIX, "Grande",
                DocumentFormat.PDF, chunks)).block(TIMEOUT);

        assertThat(stored.chunkCount()).isEqualTo(620);
        assertThat(jdbc.queryForList("SELECT content FROM retrieval.chunk WHERE document_id = ? "
                + "ORDER BY chunk_index", String.class, stored.documentId()))
                .hasSize(620).first().isEqualTo("fragmento 0");
        assertThat(jdbc.queryForObject("SELECT count(DISTINCT chunk_index) FROM retrieval.chunk "
                + "WHERE document_id = ?", Integer.class, stored.documentId())).isEqualTo(620);
        assertThat(jdbc.queryForObject("SELECT metadata ->> 'format' FROM retrieval.document WHERE id = ?",
                String.class, stored.documentId())).isEqualTo("pdf");
    }

    @Test
    void aFailureWhileStoringTheChunksUndoesTheWholeDocument() {
        // A NUL character is not valid in PostgreSQL text: the second chunk fails after the document was upserted.
        ParsedDocument broken = document("broken" + SUFFIX, new ParsedChunk(0, "bien", "A"),
                new ParsedChunk(1, "mal\u0000mal", "B"));

        StepVerifier.create(adapter.replaceDocument(broken))
                .expectErrorSatisfies(error -> assertThat(((HelpdeskException) error).getResponseCode())
                        .isEqualTo(ResponseCodeEnum.DATABASE_UNAVAILABLE))
                .verify(TIMEOUT);

        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.document WHERE source = ?", Integer.class,
                "broken" + SUFFIX)).isZero();
    }

    @Test
    void aFailureWhenStoringAgainKeepsTheDocumentAsItWas() {
        IngestedDocument first = adapter.replaceDocument(document("kept" + SUFFIX, new ParsedChunk(0, "original", "A")))
                .block(TIMEOUT);
        jdbc.update("UPDATE retrieval.document SET index_status = 'INDEXED', "
                + "indexed_at = now() WHERE id = ?", first.documentId());

        StepVerifier.create(adapter.replaceDocument(document("kept" + SUFFIX, new ParsedChunk(0, "nuevo\u0000", "A"))))
                .expectError(HelpdeskException.class)
                .verify(TIMEOUT);

        assertThat(jdbc.queryForList("SELECT content FROM retrieval.chunk WHERE document_id = ?", String.class,
                first.documentId())).containsExactly("original");
        assertThat(jdbc.queryForObject("SELECT index_status FROM retrieval.document WHERE id = ?", String.class,
                first.documentId())).isEqualTo("INDEXED");
    }

    @Test
    void anUnreachableDatabaseIsATechnicalFailureWithoutAResponse() {
        DatabaseClient unreachable = DatabaseClient.create(ConnectionFactories.get(
                "r2dbc:postgresql://nobody:nothing@127.0.0.1:1/none?connectTimeout=PT1S"));
        R2dbcKnowledgeBaseAdapter broken = new R2dbcKnowledgeBaseAdapter(unreachable,
                TransactionalOperator.create(new org.springframework.r2dbc.connection.R2dbcTransactionManager(
                        ConnectionFactories.get("r2dbc:postgresql://nobody:nothing@127.0.0.1:1/none"))));

        StepVerifier.create(broken.replaceDocument(document("down" + SUFFIX, new ParsedChunk(0, "x", "A"))))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(HelpdeskException.class);
                    assertThat(((HelpdeskException) error).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.DATABASE_UNAVAILABLE);
                    assertThat(error.getCause()).isNotNull();
                })
                .verify(TIMEOUT);
    }
}
