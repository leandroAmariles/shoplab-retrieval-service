package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.ProductVectorSearchPort;
import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.config.RetrievalSearchProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import io.r2dbc.postgresql.codec.Vector;
import io.r2dbc.spi.ConnectionFactory;
import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * The isolated partial HNSW search over the product chunks of the catalog, over R2DBC. Active unless
 * {@code shoplab.persistence.mode=jdbc}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "r2dbc", matchIfMissing = true)
public class R2dbcProductVectorSearchAdapter implements ProductVectorSearchPort {

    static final String SEARCH_PRODUCTS = """
            SELECT external_id AS product_id,
                   content,
                   1 - (embedding <=> $1) AS score,
                   metadata ->> 'category' AS category,
                   metadata ->> 'category_en' AS category_en,
                   (metadata ->> 'reference_price')::numeric AS reference_price,
                   COALESCE((metadata ->> 'stock')::integer, 0) AS stock,
                   COALESCE((metadata ->> 'in_stock')::boolean, false) AS in_stock
            FROM retrieval.chunk
            WHERE source_type = 'PRODUCT'
              AND embedding IS NOT NULL
              AND embedding_model = $2
            ORDER BY embedding <=> $1
            LIMIT $3
            """;

    private static final String SEARCH_PRODUCTS_FILTERED_PREFIX = """
            SELECT external_id AS product_id,
                   content,
                   1 - (embedding <=> $1) AS score,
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
              AND embedding_model = $2
            """;

    private final R2dbcCancellableSearch search;
    private final List<String> settings;

    public R2dbcProductVectorSearchAdapter(ConnectionFactory connectionFactory,
            RetrievalSearchProperties searchProperties, RetrievalHybridProperties hybrid) {
        this.search = new R2dbcCancellableSearch(connectionFactory);
        this.settings = R2dbcCancellableSearch.vectorSettings(searchProperties.hnswEfSearch(), hybrid.branchTimeout());
    }

    @Override
    public Mono<List<ProductSearchResult>> searchProducts(float[] queryVector, String embeddingModel, int limit) {
        return R2dbcCancellableSearch.requireDimensions(queryVector, Mono.defer(() -> search.query(settings,
                SEARCH_PRODUCTS, List.of(Vector.of(queryVector), embeddingModel, limit),
                R2dbcSearchRowMapper::product)));
    }

    @Override
    public Mono<List<ProductSearchResult>> searchProducts(float[] queryVector, String embeddingModel, int limit,
            MetadataFilterCriteria filters) {
        if (filters == null || !filters.hasSecondaryFilters()) {
            return searchProducts(queryVector, embeddingModel, limit);
        }
        return R2dbcCancellableSearch.requireDimensions(queryVector, Mono.defer(() -> {
            List<Object> args = new ArrayList<>();
            R2dbcChunkFilterSql.bind(args, Vector.of(queryVector));
            R2dbcChunkFilterSql.bind(args, embeddingModel);
            StringBuilder sql = new StringBuilder(SEARCH_PRODUCTS_FILTERED_PREFIX);
            R2dbcChunkFilterSql.appendProduct(sql, args, filters, "");
            sql.append(" ORDER BY embedding <=> $1 LIMIT ").append(R2dbcChunkFilterSql.bind(args, limit));
            return search.query(settings, sql.toString(), args, R2dbcSearchRowMapper::product);
        }));
    }
}
