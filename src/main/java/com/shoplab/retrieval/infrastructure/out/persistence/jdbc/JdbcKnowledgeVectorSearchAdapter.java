package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.out.blocking.BlockingCalls;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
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
 * The similarity search over the chunks of the {@code retrieval} schema. Active only with
 * {@code shoplab.persistence.mode=jdbc}, the way back of ADR-0041.
 * Blocking JDBC runs through {@link BlockingCalls}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "jdbc")
public class JdbcKnowledgeVectorSearchAdapter implements KnowledgeVectorSearchPort {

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
                   CASE WHEN jsonb_typeof(c.metadata -> 'reference_price') = 'number'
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

    public JdbcKnowledgeVectorSearchAdapter(JdbcTemplate jdbc, TransactionTemplate transaction) {
        this.jdbc = jdbc;
        this.namedJdbc = new NamedParameterJdbcTemplate(jdbc);
        this.transaction = transaction;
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
        })).onErrorMap(JdbcKnowledgeVectorSearchAdapter::isDatabaseFailure,
                JdbcKnowledgeVectorSearchAdapter::unavailable);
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
            ChunkFilterSql.append(sql, params, criteria, "c.");
            sql.append(" ORDER BY c.embedding <=> CAST(:queryVector AS public.vector) LIMIT :limit");
            return namedJdbc.query(sql.toString(), params, (rs, row) -> mapFilteredSearchResult(rs));
        })).onErrorMap(JdbcKnowledgeVectorSearchAdapter::isDatabaseFailure,
                JdbcKnowledgeVectorSearchAdapter::unavailable);
    }

    /** Shared with the lexical branch: both rank the same rows and must present them the same way. */
    static SearchResult mapFilteredSearchResult(ResultSet rs) throws SQLException {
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
                .onErrorMap(JdbcKnowledgeVectorSearchAdapter::isDatabaseFailure,
                        JdbcKnowledgeVectorSearchAdapter::unavailable);
    }

    private static boolean isDatabaseFailure(Throwable error) {
        return error instanceof DataAccessException || error instanceof TransactionException;
    }

    private static Throwable unavailable(Throwable error) {
        return ExceptionUtil.technical(ResponseCodeEnum.DATABASE_UNAVAILABLE, error);
    }
}
