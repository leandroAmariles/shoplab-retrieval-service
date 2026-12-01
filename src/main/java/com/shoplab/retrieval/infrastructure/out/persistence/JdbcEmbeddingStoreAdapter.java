package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.EmbeddingStorePort;
import com.shoplab.retrieval.domain.model.ChunkEmbedding;
import com.shoplab.retrieval.domain.model.ChunkToEmbed;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.PendingDocument;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.IndexScope;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.out.blocking.BlockingCalls;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.springframework.context.annotation.DependsOn;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Reads the chunks that wait for a vector, stores the vectors and the state of the document, and runs the similarity
 * search in the {@code retrieval} schema. Vectors are stored per document in one transaction that first checks the
 * document still has the version that was read. Blocking JDBC runs through {@link BlockingCalls}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
public class JdbcEmbeddingStoreAdapter implements EmbeddingStorePort {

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
                WHERE c.document_id = d.id AND (c.embedding IS NULL OR c.embedding_model <> ?)))
            """;
    private static final String ORDER_DOCUMENTS = " ORDER BY d.source";
    private static final String SELECT_CHUNKS = """
            SELECT id, chunk_index, content FROM retrieval.chunk WHERE document_id = ? ORDER BY chunk_index
            """;
    private static final String LOCK_DOCUMENT = "SELECT updated_at FROM retrieval.document WHERE id = ? FOR UPDATE";
    private static final String UPDATE_CHUNK_VECTOR = """
            UPDATE retrieval.chunk SET embedding = ?::public.vector, embedding_model = ? WHERE id = ?
            """;
    private static final String MARK_INDEXED = """
            UPDATE retrieval.document SET index_status = 'INDEXED', index_error = NULL, indexed_at = now()
            WHERE id = ?
            """;
    private static final String MARK_FAILED = """
            UPDATE retrieval.document SET index_status = 'ERROR', index_error = ?, indexed_at = NULL
            WHERE id = ? AND updated_at = ?
            """;
    private static final String SEARCH = """
            SELECT c.id, c.document_id, d.source, d.title, COALESCE(c.metadata ->> 'section', '') AS section,
                   c.chunk_index, c.content, 1 - (c.embedding <=> ?::public.vector) AS score
            FROM retrieval.chunk c
            JOIN retrieval.document d ON d.id = c.document_id
            WHERE c.source_type = 'KNOWLEDGE'
              AND d.source_type = 'KNOWLEDGE'
              AND c.embedding IS NOT NULL
              AND c.embedding_model = ?
            ORDER BY c.embedding <=> ?::public.vector
            LIMIT ?
            """;

    private static final String OTHER_MODELS_EXIST = """
            SELECT EXISTS (SELECT 1 FROM retrieval.chunk
                           WHERE source_type = 'KNOWLEDGE' AND embedding IS NOT NULL AND embedding_model <> ?)
            """;

    private static final String FILTERED_SEARCH_PREFIX = """
            SELECT c.id, c.document_id, d.source, d.title, COALESCE(c.metadata ->> 'section', '') AS section,
                   c.chunk_index, c.content, 1 - (c.embedding <=> CAST(:queryVector AS public.vector)) AS score,
                   c.source_type, c.external_id,
                   c.metadata ->> 'category' AS category,
                   c.metadata ->> 'category_en' AS category_en,
                   CASE WHEN c.metadata ? 'reference_price'
                             AND jsonb_typeof(c.metadata -> 'reference_price') = 'number'
                        THEN (c.metadata ->> 'reference_price')::numeric
                        ELSE NULL END AS reference_price,
                   COALESCE((c.metadata ->> 'stock')::integer, 0) AS stock,
                   COALESCE((c.metadata ->> 'in_stock')::boolean, false) AS in_stock
            FROM retrieval.chunk c
            JOIN retrieval.document d ON d.id = c.document_id
            WHERE c.source_type = :sourceType
              AND c.embedding IS NOT NULL
              AND c.embedding_model = :embeddingModel
            """;

    private final JdbcTemplate jdbc;
    private final NamedParameterJdbcTemplate namedJdbc;
    private final TransactionTemplate transaction;

    public JdbcEmbeddingStoreAdapter(JdbcTemplate jdbc, TransactionTemplate transaction) {
        this.jdbc = jdbc;
        this.namedJdbc = new NamedParameterJdbcTemplate(jdbc);
        this.transaction = transaction;
    }

    @Override
    public Flux<PendingDocument> findDocuments(IndexScope scope, String model) {
        return BlockingCalls.call(() -> headers(scope, model))
                .flatMapMany(Flux::fromIterable)
                .concatMap(header -> BlockingCalls.call(() -> withChunks(header)))
                .onErrorMap(JdbcEmbeddingStoreAdapter::isDatabaseFailure, JdbcEmbeddingStoreAdapter::unavailable);
    }

    @Override
    public Mono<Boolean> saveEmbeddings(PendingDocument document, List<ChunkEmbedding> vectors, String model) {
        return BlockingCalls.call(() -> {
            requireExpectedSize(vectors);
            return transaction.execute(status -> {
                boolean saved = store(document, vectors, model);
                if (!saved) {
                    status.setRollbackOnly();
                }
                return saved;
            });
        }).onErrorMap(JdbcEmbeddingStoreAdapter::isDatabaseFailure, JdbcEmbeddingStoreAdapter::unavailable);
    }

    @Override
    public Mono<Void> markFailed(PendingDocument document, String reason) {
        return BlockingCalls.run(() -> jdbc.update(MARK_FAILED, reason, document.documentId(),
                        OffsetDateTime.ofInstant(document.version(), ZoneOffset.UTC)))
                .onErrorMap(JdbcEmbeddingStoreAdapter::isDatabaseFailure, JdbcEmbeddingStoreAdapter::unavailable);
    }

    @Override
    public Mono<List<SearchResult>> search(float[] query, String model, int limit) {
        return BlockingCalls.call(() -> transaction.execute(status -> {
            jdbc.execute("SET LOCAL hnsw.iterative_scan = relaxed_order");
            String literal = VectorLiteral.of(query);
            return jdbc.query(SEARCH, (rs, row) -> new SearchResult(rs.getObject("id", UUID.class),
                    rs.getObject("document_id", UUID.class), rs.getString("source"), rs.getString("title"),
                    rs.getString("section"), rs.getInt("chunk_index"), rs.getString("content"), rs.getDouble("score")),
                    literal, model, literal, limit);
        })).onErrorMap(JdbcEmbeddingStoreAdapter::isDatabaseFailure, JdbcEmbeddingStoreAdapter::unavailable);
    }

    @Override
    public Mono<List<SearchResult>> search(float[] query, String model, int limit, MetadataFilterCriteria filters) {
        MetadataFilterCriteria criteria = filters == null ? MetadataFilterCriteria.defaultKnowledge() : filters;
        if (!criteria.hasSecondaryFilters() && criteria.sourceType() == ChunkSourceType.KNOWLEDGE) {
            return search(query, model, limit);
        }
        return BlockingCalls.call(() -> transaction.execute(status -> {
            jdbc.execute("SET LOCAL hnsw.iterative_scan = relaxed_order");
            String literal = VectorLiteral.of(query);
            StringBuilder sql = new StringBuilder(FILTERED_SEARCH_PREFIX);
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("queryVector", literal)
                    .addValue("sourceType", criteria.sourceType().name())
                    .addValue("embeddingModel", model)
                    .addValue("limit", limit);
            appendMetadataPredicates(sql, params, criteria);
            sql.append(" ORDER BY c.embedding <=> CAST(:queryVector AS public.vector) LIMIT :limit");
            return namedJdbc.query(sql.toString(), params, (rs, row) -> mapFilteredSearchResult(rs));
        })).onErrorMap(JdbcEmbeddingStoreAdapter::isDatabaseFailure, JdbcEmbeddingStoreAdapter::unavailable);
    }

    private static void appendMetadataPredicates(StringBuilder sql, MapSqlParameterSource params,
            MetadataFilterCriteria criteria) {
        if (criteria.sourceType() == ChunkSourceType.KNOWLEDGE) {
            sql.append(" AND d.source_type = 'KNOWLEDGE'");
            if (!criteria.topics().isEmpty()) {
                sql.append(" AND c.metadata ->> 'topic' IN (:topics)");
                params.addValue("topics", criteria.topics());
            }
            if (criteria.documentType() != null) {
                sql.append(" AND c.metadata ->> 'type' = :documentType");
                params.addValue("documentType", criteria.documentType());
            }
            return;
        }
        if (criteria.category() != null) {
            sql.append(" AND (lower(replace(COALESCE(c.metadata ->> 'category', ''), '_', ' ')) = "
                    + "lower(replace(:category, '_', ' ')) "
                    + "OR lower(replace(COALESCE(c.metadata ->> 'category_en', ''), '_', ' ')) = "
                    + "lower(replace(:category, '_', ' ')))");
            params.addValue("category", criteria.category());
        }
        if (criteria.minPrice() != null) {
            sql.append(" AND c.metadata ? 'reference_price' "
                    + "AND jsonb_typeof(c.metadata -> 'reference_price') = 'number' "
                    + "AND (c.metadata ->> 'reference_price')::numeric >= :minPrice");
            params.addValue("minPrice", criteria.minPrice());
        }
        if (criteria.maxPrice() != null) {
            sql.append(" AND c.metadata ? 'reference_price' "
                    + "AND jsonb_typeof(c.metadata -> 'reference_price') = 'number' "
                    + "AND (c.metadata ->> 'reference_price')::numeric <= :maxPrice");
            params.addValue("maxPrice", criteria.maxPrice());
        }
        if (criteria.inStock() != null) {
            sql.append(" AND c.metadata ? 'in_stock' "
                    + "AND jsonb_typeof(c.metadata -> 'in_stock') = 'boolean' "
                    + "AND (c.metadata ->> 'in_stock')::boolean = :inStock");
            params.addValue("inStock", criteria.inStock());
        }
    }

    private static SearchResult mapFilteredSearchResult(ResultSet rs) throws SQLException {
        String sourceType = rs.getString("source_type");
        String title = rs.getString("title");
        String section = rs.getString("section");
        if (ChunkSourceType.PRODUCT.name().equals(sourceType)) {
            title = formatProductTitle(rs.getString("category_en"), rs.getString("category"));
            section = formatProductSection(rs.getString("external_id"),
                    rs.getObject("reference_price", BigDecimal.class), rs.getInt("stock"), rs.getBoolean("in_stock"));
        }
        return new SearchResult(
                rs.getObject("id", UUID.class),
                rs.getObject("document_id", UUID.class),
                rs.getString("source"),
                title,
                section,
                rs.getInt("chunk_index"),
                rs.getString("content"),
                rs.getDouble("score"));
    }

    private static String formatProductTitle(String categoryEn, String categoryPt) {
        String raw = categoryEn != null && !categoryEn.isBlank() ? categoryEn : categoryPt;
        if (raw == null || raw.isBlank()) {
            return "Producto de catálogo";
        }
        String words = raw.replace('_', ' ').strip();
        return words.substring(0, 1).toUpperCase(Locale.ROOT) + words.substring(1);
    }

    private static String formatProductSection(String externalId, BigDecimal referencePrice, int stock,
            boolean inStock) {
        String shortId = externalId != null && externalId.length() > 8
                ? externalId.substring(0, 8) : (externalId == null ? "catalog" : externalId);
        String priceText = referencePrice == null ? "Precio no disponible"
                : "R$ " + referencePrice.setScale(2, RoundingMode.HALF_UP).toPlainString();
        String stockText = inStock ? "En stock (" + stock + ")" : "Agotado";
        return "Ref. " + shortId + " · " + priceText + " · " + stockText;
    }

    @Override
    public Mono<Boolean> hasChunksFromOtherModels(String model) {
        return BlockingCalls.call(() -> jdbc.queryForObject(OTHER_MODELS_EXIST, Boolean.class, model))
                .onErrorMap(JdbcEmbeddingStoreAdapter::isDatabaseFailure, JdbcEmbeddingStoreAdapter::unavailable);
    }

    private List<DocumentHeader> headers(IndexScope scope, String model) {
        return switch (scope) {
            case PENDING -> jdbc.query(SELECT_DOCUMENTS + PENDING_FILTER + ORDER_DOCUMENTS, DocumentHeader::of);
            case RETRY -> jdbc.query(SELECT_DOCUMENTS + RETRY_FILTER + ORDER_DOCUMENTS, DocumentHeader::of);
            case OTHER_MODEL -> jdbc.query(SELECT_DOCUMENTS + OTHER_MODEL_FILTER + ORDER_DOCUMENTS,
                    DocumentHeader::of, model);
            case ALL -> jdbc.query(SELECT_DOCUMENTS + ORDER_DOCUMENTS, DocumentHeader::of);
        };
    }

    private PendingDocument withChunks(DocumentHeader header) {
        List<ChunkToEmbed> chunks = jdbc.query(SELECT_CHUNKS, (rs, row) -> new ChunkToEmbed(
                rs.getObject("id", UUID.class), rs.getInt("chunk_index"), rs.getString("content")), header.id());
        return new PendingDocument(header.id(), header.source(), header.version(), chunks);
    }

    private boolean store(PendingDocument document, List<ChunkEmbedding> vectors, String model) {
        List<OffsetDateTime> current = jdbc.query(LOCK_DOCUMENT,
                (rs, row) -> rs.getObject("updated_at", OffsetDateTime.class), document.documentId());
        if (current.isEmpty() || !current.get(0).toInstant().equals(document.version())) {
            return false;
        }
        int[][] updated = jdbc.batchUpdate(UPDATE_CHUNK_VECTOR, vectors, BATCH_SIZE, (statement, vector) -> {
            statement.setString(1, VectorLiteral.of(vector.vector()));
            statement.setString(2, model);
            statement.setObject(3, vector.chunkId());
        });
        for (int[] counts : updated) {
            for (int count : counts) {
                if (count == 0) {
                    return false;
                }
            }
        }
        jdbc.update(MARK_INDEXED, document.documentId());
        return true;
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

    private static boolean isDatabaseFailure(Throwable error) {
        return error instanceof DataAccessException || error instanceof TransactionException;
    }

    private static Throwable unavailable(Throwable error) {
        return ExceptionUtil.technical(ResponseCodeEnum.DATABASE_UNAVAILABLE, error);
    }

    private record DocumentHeader(UUID id, String source, Instant version) {

        static DocumentHeader of(java.sql.ResultSet rs, int row) throws java.sql.SQLException {
            return new DocumentHeader(rs.getObject("id", UUID.class), rs.getString("source"),
                    rs.getObject("updated_at", OffsetDateTime.class).toInstant());
        }
    }
}
