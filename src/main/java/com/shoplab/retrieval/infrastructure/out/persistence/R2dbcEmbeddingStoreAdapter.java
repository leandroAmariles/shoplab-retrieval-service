package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.EmbeddingStorePort;
import com.shoplab.retrieval.domain.model.ChunkEmbedding;
import com.shoplab.retrieval.domain.model.ChunkToEmbed;
import com.shoplab.retrieval.domain.model.PendingDocument;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.IndexScope;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import io.r2dbc.postgresql.codec.Vector;
import io.r2dbc.spi.Readable;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Reads the chunks that wait for a vector and stores the vectors and the state of the document in the
 * {@code retrieval} schema, over R2DBC. Vectors are stored per document in one short transaction that first locks
 * the document and checks it still has the version that was read (ADR-0017); the vectors are computed before it, so
 * a transaction never waits for the model. Active unless {@code shoplab.persistence.mode=jdbc}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "r2dbc", matchIfMissing = true)
public class R2dbcEmbeddingStoreAdapter implements EmbeddingStorePort {

    private static final int BATCH_SIZE = 500;

    private static final String SELECT_DOCUMENTS = """
            SELECT d.id, d.source, d.updated_at FROM retrieval.document d
            WHERE d.source_type = 'KNOWLEDGE'
              AND EXISTS (SELECT 1 FROM retrieval.chunk c WHERE c.document_id = d.id)
            """;
    private static final String PENDING_FILTER = "AND d.index_status = 'PENDING'";
    private static final String RETRY_FILTER = "AND d.index_status IN ('PENDING', 'ERROR')";
    private static final String OTHER_MODEL_FILTER = """
            AND (d.index_status IN ('PENDING', 'ERROR') OR EXISTS (
                SELECT 1 FROM retrieval.chunk c
                WHERE c.document_id = d.id AND (c.embedding IS NULL OR c.embedding_model <> $1)))
            """;
    private static final String ORDER_DOCUMENTS = " ORDER BY d.source";
    private static final String SELECT_CHUNKS = """
            SELECT id, chunk_index, content FROM retrieval.chunk WHERE document_id = $1 ORDER BY chunk_index
            """;
    private static final String LOCK_DOCUMENT = "SELECT updated_at FROM retrieval.document WHERE id = $1 FOR UPDATE";
    /** One statement per batch: row by row, the driver pays a round trip of its own for each of the 500 chunks. */
    private static final String UPDATE_CHUNK_VECTORS = """
            UPDATE retrieval.chunk c SET embedding = v.embedding, embedding_model = $3
            FROM unnest($1::uuid[], $2::vector[]) AS v(id, embedding)
            WHERE c.id = v.id
            """;
    private static final String MARK_INDEXED = """
            UPDATE retrieval.document SET index_status = 'INDEXED', index_error = NULL, indexed_at = now()
            WHERE id = $1
            """;
    private static final String MARK_FAILED = """
            UPDATE retrieval.document SET index_status = 'ERROR', index_error = $1, indexed_at = NULL
            WHERE id = $2 AND updated_at = $3
            """;

    private final DatabaseClient databaseClient;
    private final TransactionalOperator transaction;

    public R2dbcEmbeddingStoreAdapter(DatabaseClient databaseClient, TransactionalOperator transaction) {
        this.databaseClient = databaseClient;
        this.transaction = transaction;
    }

    /**
     * The headers are read whole, and only then does each document load its chunks, so the connection goes back to
     * the pool between documents and is not held while the caller waits for the model.
     */
    @Override
    public Flux<PendingDocument> findDocuments(IndexScope scope, String model) {
        return R2dbcPersistenceErrors.translate(headers(scope, model)
                .collectList()
                .flatMapMany(Flux::fromIterable)
                .concatMap(header -> R2dbcDemand.onDemand(() -> withChunks(header))));
    }

    /**
     * All or nothing: the vectors are checked and the document is locked and compared with the version that was read
     * in a short transaction. If the document changed, or a chunk is gone, the transaction is rolled back and the
     * answer is false.
     */
    @Override
    public Mono<Boolean> saveEmbeddings(PendingDocument document, List<ChunkEmbedding> vectors, String model) {
        return R2dbcPersistenceErrors.translate(Mono.defer(() -> {
            requireExpectedSize(vectors);
            return transaction.execute(status -> store(document, vectors, model).doOnNext(saved -> {
                if (!saved) {
                    status.setRollbackOnly();
                }
            })).single();
        }));
    }

    @Override
    public Mono<Void> markFailed(PendingDocument document, String reason) {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(MARK_FAILED)
                .bind(0, reason)
                .bind(1, document.documentId())
                .bind(2, OffsetDateTime.ofInstant(document.version(), ZoneOffset.UTC))
                .fetch().rowsUpdated().then());
    }

    private Flux<DocumentHeader> headers(IndexScope scope, String model) {
        DatabaseClient.GenericExecuteSpec spec = switch (scope) {
            case PENDING -> databaseClient.sql(SELECT_DOCUMENTS + PENDING_FILTER + ORDER_DOCUMENTS);
            case RETRY -> databaseClient.sql(SELECT_DOCUMENTS + RETRY_FILTER + ORDER_DOCUMENTS);
            case OTHER_MODEL -> databaseClient.sql(SELECT_DOCUMENTS + OTHER_MODEL_FILTER + ORDER_DOCUMENTS)
                    .bind(0, model);
            case ALL -> databaseClient.sql(SELECT_DOCUMENTS + ORDER_DOCUMENTS);
        };
        return spec.map(DocumentHeader::of).all();
    }

    private Mono<PendingDocument> withChunks(DocumentHeader header) {
        return databaseClient.sql(SELECT_CHUNKS)
                .bind(0, header.id())
                .map(row -> new ChunkToEmbed(row.get("id", UUID.class), row.get("chunk_index", Integer.class),
                        row.get("content", String.class)))
                .all()
                .collectList()
                .map(chunks -> new PendingDocument(header.id(), header.source(), header.version(), chunks));
    }

    private Mono<Boolean> store(PendingDocument document, List<ChunkEmbedding> vectors, String model) {
        return databaseClient.sql(LOCK_DOCUMENT)
                .bind(0, document.documentId())
                .map(row -> row.get("updated_at", OffsetDateTime.class).toInstant())
                .all()
                .collectList()
                .flatMap(current -> {
                    if (current.isEmpty() || !current.get(0).equals(document.version())) {
                        return Mono.just(false);
                    }
                    return writeVectors(vectors, model).flatMap(complete -> complete
                            ? markIndexed(document.documentId()) : Mono.just(false));
                });
    }

    /**
     * True when every chunk of every batch was updated. A batch that updates fewer rows than it has vectors (a chunk
     * that is gone, or the same chunk twice) is a failure: the caller rolls the whole document back.
     */
    private Mono<Boolean> writeVectors(List<ChunkEmbedding> vectors, String model) {
        return Flux.fromIterable(partition(vectors))
                .concatMap(batch -> writeBatch(batch, model))
                .all(complete -> complete);
    }

    private Mono<Boolean> writeBatch(List<ChunkEmbedding> batch, String model) {
        UUID[] ids = new UUID[batch.size()];
        Vector[] embeddings = new Vector[batch.size()];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = batch.get(i).chunkId();
            embeddings[i] = Vector.of(batch.get(i).vector());
        }
        return databaseClient.sql(UPDATE_CHUNK_VECTORS)
                .bind(0, ids)
                .bind(1, embeddings)
                .bind(2, model)
                .fetch()
                .rowsUpdated()
                .map(updated -> updated == batch.size());
    }

    private static List<List<ChunkEmbedding>> partition(List<ChunkEmbedding> vectors) {
        List<List<ChunkEmbedding>> batches = new ArrayList<>();
        for (int from = 0; from < vectors.size(); from += BATCH_SIZE) {
            batches.add(vectors.subList(from, Math.min(vectors.size(), from + BATCH_SIZE)));
        }
        return batches;
    }

    private Mono<Boolean> markIndexed(UUID documentId) {
        return databaseClient.sql(MARK_INDEXED).bind(0, documentId).fetch().rowsUpdated().thenReturn(true);
    }

    private static void requireExpectedSize(List<ChunkEmbedding> vectors) {
        for (ChunkEmbedding vector : vectors) {
            if (vector.vector() == null || vector.vector().length != RetrievalConstants.EMBEDDING_DIMENSIONS) {
                throw ExceptionUtil.technical(ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH,
                        new IllegalArgumentException("A vector does not have "
                                + RetrievalConstants.EMBEDDING_DIMENSIONS + " values"));
            }
        }
    }

    private record DocumentHeader(UUID id, String source, Instant version) {

        static DocumentHeader of(Readable row) {
            return new DocumentHeader(row.get("id", UUID.class), row.get("source", String.class),
                    row.get("updated_at", OffsetDateTime.class).toInstant());
        }
    }
}
