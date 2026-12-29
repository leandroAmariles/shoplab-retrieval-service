package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import com.shoplab.retrieval.application.port.out.ProductVectorSearchPort;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.out.blocking.BlockingCalls;
import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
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
 * The isolated partial HNSW search over the product chunks of the catalog. Active only with
 * {@code shoplab.persistence.mode=jdbc}, the way back of ADR-0041.
 * Blocking JDBC runs strictly through {@link BlockingCalls}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "jdbc")
public class JdbcProductVectorSearchAdapter implements ProductVectorSearchPort {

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
                   CASE WHEN jsonb_typeof(metadata -> 'reference_price') = 'number'
                        THEN (metadata ->> 'reference_price')::numeric
                        ELSE NULL END AS reference_price,
                   COALESCE((metadata ->> 'stock')::integer, 0) AS stock,
                   COALESCE((metadata ->> 'in_stock')::boolean, false) AS in_stock
            FROM retrieval.chunk
            WHERE source_type = 'PRODUCT'
              AND embedding IS NOT NULL
              AND embedding_model = :embeddingModel
            """;

    private final JdbcTemplate jdbc;
    private final NamedParameterJdbcTemplate namedJdbc;
    private final TransactionTemplate transaction;

    public JdbcProductVectorSearchAdapter(JdbcTemplate jdbc, TransactionTemplate transaction) {
        this.jdbc = jdbc;
        this.namedJdbc = new NamedParameterJdbcTemplate(jdbc);
        this.transaction = transaction;
    }

    @Override
    public Mono<List<ProductSearchResult>> searchProducts(float[] queryVector, String embeddingModel, int limit) {
        return BlockingCalls.call(() -> transaction.execute(status -> {
            jdbc.execute("SET LOCAL hnsw.iterative_scan = relaxed_order");
            String literal = VectorLiteral.of(queryVector);
            return jdbc.query(SEARCH_PRODUCTS, (rs, row) -> mapSearchResult(rs),
                    literal, embeddingModel, literal, limit);
        })).onErrorMap(JdbcProductVectorSearchAdapter::isDatabaseFailure,
                JdbcProductVectorSearchAdapter::unavailable);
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
            ChunkFilterSql.appendProduct(sql, params, filters, "");
            sql.append(" ORDER BY embedding <=> CAST(:queryVector AS public.vector) LIMIT :limit");
            return namedJdbc.query(sql.toString(), params, (rs, row) -> mapSearchResult(rs));
        })).onErrorMap(JdbcProductVectorSearchAdapter::isDatabaseFailure,
                JdbcProductVectorSearchAdapter::unavailable);
    }

    /** Shared with the lexical branch: both rank the same rows and must present them the same way. */
    static ProductSearchResult mapSearchResult(ResultSet rs) throws SQLException {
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

    private static boolean isDatabaseFailure(Throwable error) {
        return error instanceof DataAccessException || error instanceof TransactionException;
    }

    private static Throwable unavailable(Throwable error) {
        return ExceptionUtil.technical(ResponseCodeEnum.DATABASE_UNAVAILABLE, error);
    }
}
