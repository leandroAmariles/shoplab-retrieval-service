package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.config.RetrievalSearchProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import io.r2dbc.postgresql.codec.Vector;
import io.r2dbc.spi.ConnectionFactory;
import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * The similarity search over the chunks of the {@code retrieval} schema, over R2DBC with the binary codec of pgvector.
 * Active unless {@code shoplab.persistence.mode=jdbc}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "r2dbc", matchIfMissing = true)
public class R2dbcKnowledgeVectorSearchAdapter implements KnowledgeVectorSearchPort {

    static final String SEARCH = """
            SELECT c.id, c.document_id, d.source, d.title, COALESCE(c.metadata ->> 'section', '') AS section,
                   c.chunk_index, c.content, 1 - (c.embedding <=> $1) AS score
            FROM retrieval.chunk c
            JOIN retrieval.document d ON d.id = c.document_id
            WHERE c.source_type = 'KNOWLEDGE'
              AND d.source_type = 'KNOWLEDGE'
              AND c.embedding IS NOT NULL
              AND c.embedding_model = $2
            ORDER BY c.embedding <=> $1
            LIMIT $3
            """;

    private static final String OTHER_MODELS_EXIST = """
            SELECT EXISTS (SELECT 1 FROM retrieval.chunk
                           WHERE source_type = 'KNOWLEDGE' AND embedding IS NOT NULL AND embedding_model <> $1) AS found
            """;

    private static final String FILTERED_SEARCH_PREFIX = """
            SELECT c.id, c.document_id, d.source, d.title, COALESCE(c.metadata ->> 'section', '') AS section,
                   c.chunk_index, c.content, 1 - (c.embedding <=> $1) AS score,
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
            """;

    private final DatabaseClient databaseClient;
    private final R2dbcCancellableSearch search;
    private final List<String> settings;

    public R2dbcKnowledgeVectorSearchAdapter(ConnectionFactory connectionFactory, DatabaseClient databaseClient,
            RetrievalSearchProperties searchProperties, RetrievalHybridProperties hybrid) {
        this.databaseClient = databaseClient;
        this.search = new R2dbcCancellableSearch(connectionFactory);
        this.settings = R2dbcCancellableSearch.vectorSettings(searchProperties.hnswEfSearch(), hybrid.branchTimeout());
    }

    @Override
    public Mono<List<SearchResult>> search(float[] query, String model, int limit) {
        return R2dbcCancellableSearch.requireDimensions(query, Mono.defer(() -> search.query(settings, SEARCH,
                List.of(Vector.of(query), model, limit), R2dbcSearchRowMapper::knowledge)));
    }

    @Override
    public Mono<List<SearchResult>> search(float[] query, String model, int limit, MetadataFilterCriteria filters) {
        MetadataFilterCriteria criteria = filters == null ? MetadataFilterCriteria.defaultKnowledge() : filters;
        if (!criteria.hasSecondaryFilters() && criteria.sourceType() == ChunkSourceType.KNOWLEDGE) {
            return search(query, model, limit);
        }
        return R2dbcCancellableSearch.requireDimensions(query, Mono.defer(() -> {
            List<Object> args = new ArrayList<>();
            R2dbcChunkFilterSql.bind(args, Vector.of(query));
            StringBuilder sql = new StringBuilder(FILTERED_SEARCH_PREFIX)
                    .append(" WHERE ").append(R2dbcChunkFilterSql.sourceTypePredicate(criteria.sourceType(), "c."))
                    .append(" AND c.embedding IS NOT NULL AND c.embedding_model = ")
                    .append(R2dbcChunkFilterSql.bind(args, model));
            R2dbcChunkFilterSql.append(sql, args, criteria, "c.");
            sql.append(" ORDER BY c.embedding <=> $1 LIMIT ").append(R2dbcChunkFilterSql.bind(args, limit));
            return search.query(settings, sql.toString(), args, R2dbcSearchRowMapper::anySource);
        }));
    }

    @Override
    public Mono<Boolean> hasChunksFromOtherModels(String model) {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(OTHER_MODELS_EXIST)
                .bind(0, model)
                .map(row -> Boolean.TRUE.equals(row.get("found", Boolean.class)))
                .one());
    }
}
