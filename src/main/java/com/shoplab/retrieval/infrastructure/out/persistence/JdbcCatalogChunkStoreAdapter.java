package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.CatalogChunkStorePort;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.EmbeddedProductChunk;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.out.blocking.BlockingCalls;
import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.context.annotation.DependsOn;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import reactor.core.publisher.Mono;

/**
 * Persistence adapter for catalog product chunks, isolated partial HNSW search, and sync run lifecycle tracking.
 * Blocking JDBC runs strictly through {@link BlockingCalls}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
public class JdbcCatalogChunkStoreAdapter implements CatalogChunkStorePort {

    private static final int BATCH_SIZE = 200;

    private static final String FIND_CATALOG_DOCUMENT_ID = """
            SELECT id FROM retrieval.document WHERE source = ? AND source_type = 'CATALOG'
            """;

    private static final String FIND_EXISTING_HASHES = """
            SELECT external_id, content_hash
            FROM retrieval.chunk
            WHERE source_type = 'PRODUCT'
              AND external_id IN (:ids)
              AND embedding IS NOT NULL
              AND embedding_model = :model
            """;

    private static final String TOUCH_SYNC_RUN_ID = """
            UPDATE retrieval.chunk
            SET sync_run_id = :runId
            WHERE source_type = 'PRODUCT' AND external_id IN (:ids)
            """;

    private static final String UPSERT_PRODUCT_CHUNK = """
            INSERT INTO retrieval.chunk (
                document_id, chunk_index, content, embedding, embedding_model,
                metadata, source_type, external_id, content_hash, sync_run_id
            )
            VALUES (
                ?, nextval('retrieval.catalog_chunk_index_seq'), ?,
                ?::public.vector, ?,
                ?::jsonb, 'PRODUCT', ?, ?, ?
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
              AND (sync_run_id IS NULL OR sync_run_id <> ?)
            """;

    private static final String SEARCH_PRODUCTS = """
            SELECT external_id AS product_id,
                   content,
                   1 - (embedding <=> ?::public.vector) AS score,
                   metadata ->> 'category' AS category,
                   metadata ->> 'category_en' AS category_en,
                   (metadata ->> 'reference_price')::numeric AS reference_price,
                   COALESCE((metadata ->> 'stock')::integer, 0) AS stock,
                   COALESCE((metadata ->> 'in_stock')::boolean, false) AS in_stock
            FROM retrieval.chunk
            WHERE source_type = 'PRODUCT'
              AND embedding IS NOT NULL
              AND embedding_model = ?
            ORDER BY embedding <=> ?::public.vector
            LIMIT ?
            """;

    private static final String SEARCH_PRODUCTS_FILTERED_PREFIX = """
            SELECT external_id AS product_id,
                   content,
                   1 - (embedding <=> CAST(:queryVector AS public.vector)) AS score,
                   metadata ->> 'category' AS category,
                   metadata ->> 'category_en' AS category_en,
                   CASE WHEN metadata ? 'reference_price'
                             AND jsonb_typeof(metadata -> 'reference_price') = 'number'
                        THEN (metadata ->> 'reference_price')::numeric
                        ELSE NULL END AS reference_price,
                   COALESCE((metadata ->> 'stock')::integer, 0) AS stock,
                   COALESCE((metadata ->> 'in_stock')::boolean, false) AS in_stock
            FROM retrieval.chunk
            WHERE source_type = 'PRODUCT'
              AND embedding IS NOT NULL
              AND embedding_model = :embeddingModel
            """;

    private static final String INSERT_SYNC_RUN = """
            INSERT INTO retrieval.catalog_sync_run (run_id, status, embedding_model, force_reindex, max_products)
            VALUES (?, 'RUNNING', ?, ?, ?)
            RETURNING run_id, status, embedding_model, force_reindex, max_products,
                      products_read, indexed_count, unchanged_count, deleted_count, failed_count,
                      error_code, error_detail, started_at, finished_at
            """;

    private static final String UPDATE_SYNC_PROGRESS = """
            UPDATE retrieval.catalog_sync_run
            SET products_read = ?, indexed_count = ?, unchanged_count = ?, failed_count = ?
            WHERE run_id = ?
            """;

    private static final String COMPLETE_SYNC_RUN = """
            UPDATE retrieval.catalog_sync_run
            SET status = 'COMPLETED',
                products_read = ?,
                indexed_count = ?,
                unchanged_count = ?,
                deleted_count = ?,
                failed_count = ?,
                finished_at = now()
            WHERE run_id = ?
            """;

    private static final String FAIL_SYNC_RUN = """
            UPDATE retrieval.catalog_sync_run
            SET status = 'FAILED',
                products_read = ?,
                indexed_count = ?,
                unchanged_count = ?,
                failed_count = ?,
                error_code = ?,
                error_detail = ?,
                finished_at = now()
            WHERE run_id = ?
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
                error_code = ?,
                error_detail = ?,
                finished_at = now()
            WHERE status = 'RUNNING'
            """;

    private final JdbcTemplate jdbc;
    private final NamedParameterJdbcTemplate namedJdbc;
    private final TransactionTemplate transaction;

    public JdbcCatalogChunkStoreAdapter(JdbcTemplate jdbc, TransactionTemplate transaction) {
        this.jdbc = jdbc;
        this.namedJdbc = new NamedParameterJdbcTemplate(jdbc);
        this.transaction = transaction;
    }

    @Override
    public Mono<UUID> findCatalogDocumentId() {
        return BlockingCalls.call(() -> jdbc.queryForObject(FIND_CATALOG_DOCUMENT_ID, UUID.class,
                RetrievalConstants.CATALOG_DOCUMENT_SOURCE))
                .onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<Map<String, String>> findExistingHashes(List<String> productIds, String embeddingModel) {
        if (productIds.isEmpty()) {
            return Mono.just(Map.of());
        }
        return BlockingCalls.call(() -> {
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("ids", productIds)
                    .addValue("model", embeddingModel);
            Map<String, String> hashes = new HashMap<>();
            namedJdbc.query(FIND_EXISTING_HASHES, params, rs -> {
                hashes.put(rs.getString("external_id"), rs.getString("content_hash"));
            });
            return Map.copyOf(hashes);
        }).onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<Integer> touchSyncRunId(List<String> productIds, UUID runId) {
        if (productIds.isEmpty()) {
            return Mono.just(0);
        }
        return BlockingCalls.call(() -> {
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("runId", runId)
                    .addValue("ids", productIds);
            return namedJdbc.update(TOUCH_SYNC_RUN_ID, params);
        }).onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<Integer> upsertProductChunks(UUID catalogDocumentId, List<EmbeddedProductChunk> chunks,
            String embeddingModel, UUID runId) {
        if (chunks.isEmpty()) {
            return Mono.just(0);
        }
        return BlockingCalls.call(() -> {
            requireExpectedDimensions(chunks);
            return transaction.execute(status -> {
                int[][] counts = jdbc.batchUpdate(UPSERT_PRODUCT_CHUNK, chunks, BATCH_SIZE, (ps, item) -> {
                    ps.setObject(1, catalogDocumentId);
                    ps.setString(2, item.chunk().content());
                    ps.setString(3, VectorLiteral.of(item.vector()));
                    ps.setString(4, embeddingModel);
                    ps.setString(5, item.chunk().metadataJson());
                    ps.setString(6, item.chunk().productId());
                    ps.setString(7, item.chunk().contentHash());
                    ps.setObject(8, runId);
                });
                int total = 0;
                for (int[] batch : counts) {
                    for (int count : batch) {
                        if (count != 0) {
                            total++;
                        }
                    }
                }
                return total;
            });
        }).onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<Integer> deleteStaleProducts(UUID runId) {
        return BlockingCalls.call(() -> jdbc.update(DELETE_STALE_PRODUCTS, runId))
                .onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<List<ProductSearchResult>> searchProducts(float[] queryVector, String embeddingModel, int limit) {
        return BlockingCalls.call(() -> transaction.execute(status -> {
            jdbc.execute("SET LOCAL hnsw.iterative_scan = relaxed_order");
            String literal = VectorLiteral.of(queryVector);
            return jdbc.query(SEARCH_PRODUCTS, (rs, row) -> mapSearchResult(rs),
                    literal, embeddingModel, literal, limit);
        })).onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<List<ProductSearchResult>> searchProducts(float[] queryVector, String embeddingModel, int limit,
            MetadataFilterCriteria filters) {
        if (filters == null || !filters.hasSecondaryFilters()) {
            return searchProducts(queryVector, embeddingModel, limit);
        }
        return BlockingCalls.call(() -> transaction.execute(status -> {
            jdbc.execute("SET LOCAL hnsw.iterative_scan = relaxed_order");
            String literal = VectorLiteral.of(queryVector);
            StringBuilder sql = new StringBuilder(SEARCH_PRODUCTS_FILTERED_PREFIX);
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("queryVector", literal)
                    .addValue("embeddingModel", embeddingModel)
                    .addValue("limit", limit);
            if (filters.category() != null) {
                sql.append(" AND (lower(replace(COALESCE(metadata ->> 'category', ''), '_', ' ')) = "
                        + "lower(replace(:category, '_', ' ')) "
                        + "OR lower(replace(COALESCE(metadata ->> 'category_en', ''), '_', ' ')) = "
                        + "lower(replace(:category, '_', ' ')))");
                params.addValue("category", filters.category());
            }
            if (filters.minPrice() != null) {
                sql.append(" AND metadata ? 'reference_price' "
                        + "AND jsonb_typeof(metadata -> 'reference_price') = 'number' "
                        + "AND (metadata ->> 'reference_price')::numeric >= :minPrice");
                params.addValue("minPrice", filters.minPrice());
            }
            if (filters.maxPrice() != null) {
                sql.append(" AND metadata ? 'reference_price' "
                        + "AND jsonb_typeof(metadata -> 'reference_price') = 'number' "
                        + "AND (metadata ->> 'reference_price')::numeric <= :maxPrice");
                params.addValue("maxPrice", filters.maxPrice());
            }
            if (filters.inStock() != null) {
                sql.append(" AND metadata ? 'in_stock' "
                        + "AND jsonb_typeof(metadata -> 'in_stock') = 'boolean' "
                        + "AND (metadata ->> 'in_stock')::boolean = :inStock");
                params.addValue("inStock", filters.inStock());
            }
            sql.append(" ORDER BY embedding <=> CAST(:queryVector AS public.vector) LIMIT :limit");
            return namedJdbc.query(sql.toString(), params, (rs, row) -> mapSearchResult(rs));
        })).onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<CatalogSyncStatus> createSyncRun(UUID runId, String embeddingModel, CatalogSyncCommand command) {
        return BlockingCalls.call(() -> jdbc.queryForObject(INSERT_SYNC_RUN,
                (rs, row) -> mapSyncStatus(rs),
                runId, embeddingModel, command.force(), command.maxProducts()))
                .onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<Void> updateSyncProgress(UUID runId, int productsRead, int indexedCount, int unchangedCount,
            int failedCount) {
        return BlockingCalls.run(() -> jdbc.update(UPDATE_SYNC_PROGRESS,
                productsRead, indexedCount, unchangedCount, failedCount, runId))
                .onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<Void> completeSyncRun(UUID runId, int productsRead, int indexedCount, int unchangedCount,
            int deletedCount, int failedCount) {
        return BlockingCalls.run(() -> jdbc.update(COMPLETE_SYNC_RUN,
                productsRead, indexedCount, unchangedCount, deletedCount, failedCount, runId))
                .onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<Void> failSyncRun(UUID runId, int productsRead, int indexedCount, int unchangedCount,
            int failedCount, String errorCode, String errorDetail) {
        return BlockingCalls.run(() -> jdbc.update(FAIL_SYNC_RUN,
                productsRead, indexedCount, unchangedCount, failedCount, errorCode, errorDetail, runId))
                .onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<Optional<CatalogSyncStatus>> findLatestSyncRun() {
        return BlockingCalls.call(() -> {
            List<CatalogSyncStatus> rows = jdbc.query(FIND_LATEST_SYNC_RUN,
                    (rs, row) -> mapSyncStatus(rs));
            return rows.isEmpty() ? Optional.<CatalogSyncStatus>empty() : Optional.of(rows.get(0));
        }).onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    @Override
    public Mono<Integer> reconcileOrphanRunningRuns(String errorCode, String errorDetail) {
        return BlockingCalls.call(() -> jdbc.update(RECONCILE_ORPHANS, errorCode, errorDetail))
                .onErrorMap(JdbcCatalogChunkStoreAdapter::isDatabaseFailure, JdbcCatalogChunkStoreAdapter::unavailable);
    }

    private static ProductSearchResult mapSearchResult(ResultSet rs) throws SQLException {
        return new ProductSearchResult(
                rs.getString("product_id"),
                rs.getString("content"),
                rs.getDouble("score"),
                rs.getString("category"),
                rs.getString("category_en"),
                rs.getObject("reference_price", BigDecimal.class),
                rs.getInt("stock"),
                rs.getBoolean("in_stock"));
    }

    private static CatalogSyncStatus mapSyncStatus(ResultSet rs) throws SQLException {
        return new CatalogSyncStatus(
                rs.getObject("run_id", UUID.class),
                CatalogSyncState.fromExternalValue(rs.getString("status")),
                rs.getString("embedding_model"),
                rs.getBoolean("force_reindex"),
                rs.getObject("max_products", Integer.class),
                rs.getInt("products_read"),
                rs.getInt("indexed_count"),
                rs.getInt("unchanged_count"),
                rs.getInt("deleted_count"),
                rs.getInt("failed_count"),
                rs.getString("error_code"),
                rs.getString("error_detail"),
                toInstant(rs, "started_at"),
                toInstant(rs, "finished_at"));
    }

    private static Instant toInstant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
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

    private static boolean isDatabaseFailure(Throwable error) {
        return error instanceof DataAccessException || error instanceof TransactionException;
    }

    private static Throwable unavailable(Throwable error) {
        return ExceptionUtil.technical(ResponseCodeEnum.DATABASE_UNAVAILABLE, error);
    }
}
