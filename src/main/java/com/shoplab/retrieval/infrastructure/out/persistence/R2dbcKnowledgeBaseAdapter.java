package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.KnowledgeBasePort;
import com.shoplab.retrieval.domain.model.IngestedDocument;
import com.shoplab.retrieval.domain.model.ParsedChunk;
import com.shoplab.retrieval.domain.model.ParsedDocument;
import io.r2dbc.spi.Statement;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Stores documents and chunks in the {@code retrieval} schema, which only this module reads and writes. The chunks
 * are stored without vector and the document is left pending: the embeddings step (specs/LAB-21) completes them.
 * Everything runs over R2DBC in one transaction, so either the document and all its chunks are stored or nothing is.
 * Active unless {@code shoplab.persistence.mode=jdbc}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "r2dbc", matchIfMissing = true)
public class R2dbcKnowledgeBaseAdapter implements KnowledgeBasePort {

    private static final int BATCH_SIZE = 500;

    private static final String UPSERT_DOCUMENT = """
            INSERT INTO retrieval.document (source, title, metadata)
            VALUES ($1, $2, jsonb_build_object('format', $3::text))
            ON CONFLICT (source) DO UPDATE
            SET title = EXCLUDED.title, metadata = EXCLUDED.metadata, updated_at = now(),
                index_status = 'PENDING', index_error = NULL, indexed_at = NULL
            RETURNING id, (xmax = 0) AS inserted
            """;
    private static final String DELETE_CHUNKS = "DELETE FROM retrieval.chunk WHERE document_id = $1";
    private static final String INSERT_CHUNK = """
            INSERT INTO retrieval.chunk (document_id, chunk_index, content, metadata, source_type)
            VALUES ($1, $2, $3, jsonb_strip_nulls(jsonb_build_object('source_type', 'knowledge', 'document', $4::text,
                    'section', $5::text, 'position', $6::int, 'topic', $7::text, 'type', $8::text)), 'KNOWLEDGE')
            """;

    private final DatabaseClient databaseClient;
    private final TransactionalOperator transaction;

    public R2dbcKnowledgeBaseAdapter(DatabaseClient databaseClient, TransactionalOperator transaction) {
        this.databaseClient = databaseClient;
        this.transaction = transaction;
    }

    @Override
    public Mono<IngestedDocument> replaceDocument(ParsedDocument parsed) {
        return R2dbcPersistenceErrors.translate(transaction.transactional(Mono.defer(() -> store(parsed))));
    }

    /**
     * {@code xmax = 0} on the returned row tells an insert from an update of an existing source in the same statement,
     * so two uploads of the same name cannot race on "did it exist?".
     */
    private Mono<IngestedDocument> store(ParsedDocument parsed) {
        return databaseClient.sql(UPSERT_DOCUMENT)
                .bind(0, parsed.name())
                .bind(1, parsed.title())
                .bind(2, parsed.format().getExternalValue())
                .map(row -> new Upserted(row.get("id", UUID.class),
                        Boolean.TRUE.equals(row.get("inserted", Boolean.class))))
                .one()
                .flatMap(upserted -> databaseClient.sql(DELETE_CHUNKS).bind(0, upserted.id()).fetch().rowsUpdated()
                        .then(insertChunks(upserted.id(), parsed).then())
                        .thenReturn(new IngestedDocument(upserted.id(), parsed.name(), parsed.title(),
                                parsed.chunks().size(), !upserted.inserted())));
    }

    private Flux<Long> insertChunks(UUID documentId, ParsedDocument parsed) {
        String topic = KnowledgeDocumentNames.topicOf(parsed.name());
        String docType = KnowledgeDocumentNames.typeOf(parsed.name(), topic);
        return R2dbcBatch.execute(databaseClient, INSERT_CHUNK, parsed.chunks(), BATCH_SIZE,
                (statement, chunk) -> bindChunk(statement, documentId, parsed.name(), chunk, topic, docType));
    }

    /** {@code topic}, {@code type} and {@code section} may be null; a null has to be bound with its type. */
    private static void bindChunk(Statement statement, UUID documentId, String document,
            ParsedChunk chunk, String topic, String docType) {
        statement.bind(0, documentId);
        statement.bind(1, chunk.position());
        statement.bind(2, chunk.text());
        statement.bind(3, document);
        R2dbcBatch.bindNullable(statement, 4, chunk.section());
        statement.bind(5, chunk.position());
        R2dbcBatch.bindNullable(statement, 6, topic);
        R2dbcBatch.bindNullable(statement, 7, docType);
    }

    private record Upserted(UUID id, boolean inserted) {
    }
}
