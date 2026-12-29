package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.CatalogChunkStorePort;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.EmbeddedProductChunk;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import io.r2dbc.postgresql.codec.Vector;
import io.r2dbc.spi.Readable;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

/**
 * Persistence adapter, over R2DBC, for the product chunks of the catalog and the lifecycle of the sync runs. The
 * similarity search over those chunks is not here: it is {@code ProductVectorSearchPort}, still on JDBC until LAB-139.
 * Active unless {@code shoplab.persistence.mode=jdbc}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "r2dbc", matchIfMissing = true)
public class R2dbcCatalogChunkStoreAdapter implements CatalogChunkStorePort {

    private static final int BATCH_SIZE = 200;

    private static final String FIND_CATALOG_DOCUMENT_ID = """
            SELECT id FROM retrieval.document WHERE source = $1 AND source_type = 'CATALOG'
            """;

    private static final String FIND_EXISTING_HASHES = """
            SELECT external_id, content_hash
            FROM retrieval.chunk
            WHERE source_type = 'PRODUCT'
              AND external_id = ANY($1)
              AND embedding IS NOT NULL
              AND embedding_model = $2
            """;

    private static final String TOUCH_SYNC_RUN_ID = """
            UPDATE retrieval.chunk
            SET sync_run_id = $1
            WHERE source_type = 'PRODUCT' AND external_id = ANY($2)
            """;

    private static final String UPSERT_PRODUCT_CHUNK = """
            INSERT INTO retrieval.chunk (
                document_id, chunk_index, content, embedding, embedding_model,
                metadata, source_type, external_id, content_hash, sync_run_id
            )
            VALUES (
                $1, nextval('retrieval.catalog_chunk_index_seq'), $2,
                $3, $4,
                CAST($5 AS jsonb), 'PRODUCT', $6, $7, $8
            )
            ON CONFLICT (external_id) WHERE source_type = 'PRODUCT'
            DO UPDATE SET
                content         = EXCLUDED.content,
                embedding       = EXCLUDED.embedding,
                embedding_model = EXCLUDED.embedding_model,
                metadata        = EXCLUDED.metadata,
                content_hash    = EXCLUDED.content_hash,
                sync_run_id     = EXCLUDED.sync_run_id
            """;

    private static final String DELETE_STALE_PRODUCTS = """
            DELETE FROM retrieval.chunk
            WHERE source_type = 'PRODUCT'
              AND (sync_run_id IS NULL OR sync_run_id <> $1)
            """;

    private static final String INSERT_SYNC_RUN = """
            INSERT INTO retrieval.catalog_sync_run (run_id, status, embedding_model, force_reindex, max_products)
            VALUES ($1, 'RUNNING', $2, $3, $4)
            RETURNING run_id, status, embedding_model, force_reindex, max_products,
                      products_read, indexed_count, unchanged_count, deleted_count, failed_count,
                      error_code, error_detail, started_at, finished_at
            """;

    private static final String UPDATE_SYNC_PROGRESS = """
            UPDATE retrieval.catalog_sync_run
            SET products_read = $1, indexed_count = $2, unchanged_count = $3, failed_count = $4
            WHERE run_id = $5
            """;

    private static final String COMPLETE_SYNC_RUN = """
            UPDATE retrieval.catalog_sync_run
            SET status = 'COMPLETED',
                products_read = $1,
                indexed_count = $2,
                unchanged_count = $3,
                deleted_count = $4,
                failed_count = $5,
                finished_at = now()
            WHERE run_id = $6
            """;

    private static final String FAIL_SYNC_RUN = """
            UPDATE retrieval.catalog_sync_run
            SET status = 'FAILED',
                products_read = $1,
                indexed_count = $2,
                unchanged_count = $3,
                failed_count = $4,
                error_code = $5,
                error_detail = $6,
                finished_at = now()
            WHERE run_id = $7
            """;

    private static final String FIND_LATEST_SYNC_RUN = """
            SELECT run_id, status, embedding_model, force_reindex, max_products,
                   products_read, indexed_count, unchanged_count, deleted_count, failed_count,
                   error_code, error_detail, started_at, finished_at
            FROM retrieval.catalog_sync_run
            ORDER BY started_at DESC
            LIMIT 1
            """;

    private static final String RECONCILE_ORPHANS = """
            UPDATE retrieval.catalog_sync_run
            SET status = 'FAILED',
                error_code = $1,
                error_detail = $2,
                finished_at = now()
            WHERE status = 'RUNNING'
            """;

    private final DatabaseClient databaseClient;
    private final TransactionalOperator transaction;

    public R2dbcCatalogChunkStoreAdapter(DatabaseClient databaseClient, TransactionalOperator transaction) {
        this.databaseClient = databaseClient;
        this.transaction = transaction;
    }

    /** The catalog document is created by a migration; its absence is a broken database, as it is with JDBC. */
    @Override
    public Mono<UUID> findCatalogDocumentId() {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(FIND_CATALOG_DOCUMENT_ID)
                .bind(0, RetrievalConstants.CATALOG_DOCUMENT_SOURCE)
                .map(row -> row.get("id", UUID.class))
                .one()
                .switchIfEmpty(Mono.error(() -> new EmptyResultDataAccessException(
                        "The catalog document does not exist", 1))));
    }

    @Override
    public Mono<Map<String, String>> findExistingHashes(List<String> productIds, String embeddingModel) {
        if (productIds.isEmpty()) {
            return Mono.just(Map.of());
        }
        return R2dbcPersistenceErrors.translate(databaseClient.sql(FIND_EXISTING_HASHES)
                .bind(0, productIds.toArray(new String[0]))
                .bind(1, embeddingModel)
                .map(row -> Map.entry(row.get("external_id", String.class), row.get("content_hash", String.class)))
                .all()
                .collect(HashMap<String, String>::new, (hashes, entry) -> hashes.put(entry.getKey(), entry.getValue()))
                .map(Map::copyOf));
    }

    @Override
    public Mono<Integer> touchSyncRunId(List<String> productIds, UUID runId) {
        if (productIds.isEmpty()) {
            return Mono.just(0);
        }
        return R2dbcPersistenceErrors.translate(databaseClient.sql(TOUCH_SYNC_RUN_ID)
                .bind(0, runId)
                .bind(1, productIds.toArray(new String[0]))
                .fetch().rowsUpdated()
                .map(Long::intValue));
    }

    /** All the chunks of the page are stored in one transaction, in batches of at most 200. */
    @Override
    public Mono<Integer> upsertProductChunks(UUID catalogDocumentId, List<EmbeddedProductChunk> chunks,
            String embeddingModel, UUID runId) {
        if (chunks.isEmpty()) {
            return Mono.just(0);
        }
        return R2dbcPersistenceErrors.translate(Mono.defer(() -> {
            requireExpectedDimensions(chunks);
            return transaction.transactional(R2dbcBatch.execute(databaseClient, UPSERT_PRODUCT_CHUNK, chunks,
                    BATCH_SIZE, (statement, item) -> {
                        statement.bind(0, catalogDocumentId);
                        statement.bind(1, item.chunk().content());
                        statement.bind(2, Vector.of(item.vector()));
                        statement.bind(3, embeddingModel);
                        statement.bind(4, item.chunk().metadataJson());
                        statement.bind(5, item.chunk().productId());
                        statement.bind(6, item.chunk().contentHash());
                        statement.bind(7, runId);
                    }).filter(count -> count != 0).count().map(Long::intValue));
        }));
    }

    @Override
    public Mono<Integer> deleteStaleProducts(UUID runId) {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(DELETE_STALE_PRODUCTS)
                .bind(0, runId)
                .fetch().rowsUpdated()
                .map(Long::intValue));
    }

    @Override
    public Mono<CatalogSyncStatus> createSyncRun(UUID runId, String embeddingModel, CatalogSyncCommand command) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql(INSERT_SYNC_RUN)
                .bind(0, runId)
                .bind(1, embeddingModel)
                .bind(2, command.force());
        spec = command.maxProducts() == null ? spec.bindNull(3, Integer.class) : spec.bind(3, command.maxProducts());
        return R2dbcPersistenceErrors.translate(spec.map(R2dbcCatalogChunkStoreAdapter::mapSyncStatus).one());
    }

    @Override
    public Mono<Void> updateSyncProgress(UUID runId, int productsRead, int indexedCount, int unchangedCount,
            int failedCount) {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(UPDATE_SYNC_PROGRESS)
                .bind(0, productsRead)
                .bind(1, indexedCount)
                .bind(2, unchangedCount)
                .bind(3, failedCount)
                .bind(4, runId)
                .fetch().rowsUpdated().then());
    }

    @Override
    public Mono<Void> completeSyncRun(UUID runId, int productsRead, int indexedCount, int unchangedCount,
            int deletedCount, int failedCount) {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(COMPLETE_SYNC_RUN)
                .bind(0, productsRead)
                .bind(1, indexedCount)
                .bind(2, unchangedCount)
                .bind(3, deletedCount)
                .bind(4, failedCount)
                .bind(5, runId)
                .fetch().rowsUpdated().then());
    }

    @Override
    public Mono<Void> failSyncRun(UUID runId, int productsRead, int indexedCount, int unchangedCount,
            int failedCount, String errorCode, String errorDetail) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql(FAIL_SYNC_RUN)
                .bind(0, productsRead)
                .bind(1, indexedCount)
                .bind(2, unchangedCount)
                .bind(3, failedCount);
        spec = errorCode == null ? spec.bindNull(4, String.class) : spec.bind(4, errorCode);
        spec = errorDetail == null ? spec.bindNull(5, String.class) : spec.bind(5, errorDetail);
        return R2dbcPersistenceErrors.translate(spec.bind(6, runId).fetch().rowsUpdated().then());
    }

    @Override
    public Mono<Optional<CatalogSyncStatus>> findLatestSyncRun() {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(FIND_LATEST_SYNC_RUN)
                .map(R2dbcCatalogChunkStoreAdapter::mapSyncStatus)
                .all()
                .collectList()
                .map(rows -> rows.isEmpty() ? Optional.<CatalogSyncStatus>empty() : Optional.of(rows.get(0))));
    }

    @Override
    public Mono<Integer> reconcileOrphanRunningRuns(String errorCode, String errorDetail) {
        DatabaseClient.GenericExecuteSpec spec = databaseClient.sql(RECONCILE_ORPHANS);
        spec = errorCode == null ? spec.bindNull(0, String.class) : spec.bind(0, errorCode);
        spec = errorDetail == null ? spec.bindNull(1, String.class) : spec.bind(1, errorDetail);
        return R2dbcPersistenceErrors.translate(spec.fetch().rowsUpdated().map(Long::intValue));
    }

    private static CatalogSyncStatus mapSyncStatus(Readable row) {
        return new CatalogSyncStatus(
                row.get("run_id", UUID.class),
                CatalogSyncState.fromExternalValue(row.get("status", String.class)),
                row.get("embedding_model", String.class),
                Boolean.TRUE.equals(row.get("force_reindex", Boolean.class)),
                row.get("max_products", Integer.class),
                number(row, "products_read"),
                number(row, "indexed_count"),
                number(row, "unchanged_count"),
                number(row, "deleted_count"),
                number(row, "failed_count"),
                row.get("error_code", String.class),
                row.get("error_detail", String.class),
                instant(row, "started_at"),
                instant(row, "finished_at"));
    }

    private static int number(Readable row, String column) {
        Integer value = row.get(column, Integer.class);
        return value == null ? 0 : value;
    }

    private static Instant instant(Readable row, String column) {
        OffsetDateTime value = row.get(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }

    private static void requireExpectedDimensions(List<EmbeddedProductChunk> chunks) {
        for (EmbeddedProductChunk item : chunks) {
            float[] vector = item.vector();
            if (vector == null || vector.length != RetrievalConstants.EMBEDDING_DIMENSIONS) {
                throw ExceptionUtil.technical(ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH,
                        new IllegalArgumentException("Expected " + RetrievalConstants.EMBEDDING_DIMENSIONS
                                + " dimensions"));
            }
        }
    }
}
