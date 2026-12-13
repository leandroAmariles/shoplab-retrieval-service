package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.EmbeddingStorePort;
import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.domain.model.ChunkEmbedding;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.PendingDocument;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.IndexScope;
import io.r2dbc.spi.Readable;
import java.lang.reflect.Field;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * The knowledge search of the JDBC adapters run through {@link DatabaseClient} (LAB-133). The SQL is taken from the
 * JDBC adapters, never copied, so a difference in the results can only come from the way the database is reached.
 */
final class R2dbcSearchAdapters implements EmbeddingStorePort, LexicalSearchPort {

    private static final Logger LOG = LoggerFactory.getLogger(R2dbcSearchAdapters.class);
    private static final String QUERY_VECTOR = "queryVector";

    private final PocConnections connections;
    private final VectorBinding binding;
    private final JdbcLexicalSearchAdapter jdbcLexical;
    private final long lexicalTimeoutMillis;

    R2dbcSearchAdapters(PocConnections connections, VectorBinding binding, RetrievalHybridProperties hybrid) {
        this.connections = connections;
        this.binding = binding;
        this.jdbcLexical = new JdbcLexicalSearchAdapter(connections.jdbc(), hybrid);
        this.lexicalTimeoutMillis = hybrid.settings().branchTimeout().toMillis();
    }

    /** The vector search SQL of the JDBC adapter with PostgreSQL's own numbered markers. */
    static String vectorSearchSql() {
        try {
            Field field = JdbcEmbeddingStoreAdapter.class.getDeclaredField("SEARCH");
            field.setAccessible(true);
            String[] parts = ((String) field.get(null)).split("\\?", -1);
            StringBuilder sql = new StringBuilder(parts[0]);
            for (int marker = 1; marker < parts.length; marker++) {
                sql.append('$').append(marker).append(parts[marker]);
            }
            return sql.toString();
        } catch (ReflectiveOperationException error) {
            throw new IllegalStateException("The vector search of the JDBC adapter is not where it was", error);
        }
    }

    @Override
    public Mono<List<SearchResult>> search(float[] query, String model, int limit) {
        Object vector = bound(query);
        Mono<List<SearchResult>> rows = connections.client()
                .sql("SET LOCAL hnsw.iterative_scan = relaxed_order").then()
                .then(Mono.defer(() -> connections.client().sql(vectorSearchSql())
                        .bind(0, vector)
                        .bind(1, model)
                        .bind(2, vector)
                        .bind(3, limit)
                        .map(R2dbcSearchAdapters::toResult)
                        .all()
                        .collectList()));
        return rows.as(connections.transaction()::transactional)
                .doOnError(error -> LOG.error("R2DBC vector search failed", error));
    }

    @Override
    public Mono<List<SearchResult>> searchKnowledge(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria filters) {
        JdbcLexicalSearchAdapter.PreparedQuery prepared =
                jdbcLexical.knowledgeQuery(query, model, queryVector, candidates, filters);
        if (prepared == null) {
            return Mono.just(List.of());
        }
        Mono<List<SearchResult>> rows = connections.client()
                .sql("SET LOCAL statement_timeout = " + lexicalTimeoutMillis).then()
                .then(Mono.defer(() -> {
                    DatabaseClient.GenericExecuteSpec statement = connections.client().sql(prepared.sql());
                    for (String name : prepared.params().getParameterNames()) {
                        Object value = QUERY_VECTOR.equals(name)
                                ? bound(queryVector) : prepared.params().getValue(name);
                        statement = statement.bind(name, value);
                    }
                    return statement.map(R2dbcSearchAdapters::toResult).all().collectList();
                }));
        return rows.as(connections.transaction()::transactional)
                .doOnError(error -> LOG.error("R2DBC lexical search failed", error));
    }

    private Object bound(float[] vector) {
        return binding == VectorBinding.CODEC ? vector : VectorLiteral.of(vector);
    }

    private static SearchResult toResult(Readable row) {
        return new SearchResult(
                row.get("id", UUID.class),
                row.get("document_id", UUID.class),
                row.get("source", String.class),
                row.get("title", String.class),
                row.get("section", String.class),
                row.get("chunk_index", Integer.class),
                row.get("content", String.class),
                row.get("score", Double.class));
    }

    @Override
    public Flux<PendingDocument> findDocuments(IndexScope scope, String model) {
        return Flux.error(outOfScope());
    }

    @Override
    public Mono<Boolean> saveEmbeddings(PendingDocument document, List<ChunkEmbedding> vectors, String model) {
        return Mono.error(outOfScope());
    }

    @Override
    public Mono<Void> markFailed(PendingDocument document, String reason) {
        return Mono.error(outOfScope());
    }

    @Override
    public Mono<Boolean> hasChunksFromOtherModels(String model) {
        return Mono.error(outOfScope());
    }

    @Override
    public Mono<List<ProductSearchResult>> searchProducts(String query, String model, float[] queryVector,
            int candidates, MetadataFilterCriteria filters) {
        return Mono.error(outOfScope());
    }

    private static UnsupportedOperationException outOfScope() {
        return new UnsupportedOperationException("Only the knowledge search is part of the LAB-133 proof of concept");
    }

    /** How the query vector reaches the database: the driver's own codec, or the text literal used with JDBC. */
    enum VectorBinding {
        CODEC, TEXT
    }
}
