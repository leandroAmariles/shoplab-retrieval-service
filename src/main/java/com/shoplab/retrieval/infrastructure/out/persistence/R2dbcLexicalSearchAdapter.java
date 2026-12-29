package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import io.r2dbc.postgresql.codec.Vector;
import io.r2dbc.spi.ConnectionFactory;
import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * The full-text branch of the hybrid search over {@code retrieval.chunk_lexical} (specs/LAB-35, research D-3 and D-6),
 * over R2DBC. Active unless {@code shoplab.persistence.mode=jdbc}.
 *
 * <p>The terms of the query are obtained with PostgreSQL's own parser, the one that indexed the text, and joined with
 * OR as quoted literals: nothing the user typed is ever read as a search operator. The query has two levels: the inner
 * one finds and ranks the matching chunks under the same eligibility and filters as the vector branch; the outer one
 * computes the cosine similarity only for the few candidates that survive.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "r2dbc", matchIfMissing = true)
public class R2dbcLexicalSearchAdapter implements LexicalSearchPort {

    private static final String QUERY_TERMS = """
            WITH q AS MATERIALIZED (
                SELECT (SELECT string_agg('''' || replace(replace(term, '\\', '\\\\'), '''', '''''') || '''', ' | ')
                        FROM unnest(tsvector_to_array(to_tsvector('retrieval.shoplab_fts'::regconfig,
                                                                  retrieval.lexical_normalize(CAST($1 AS text)))))
                             AS term
                        WHERE term <> ALL (string_to_array(CAST($2 AS text), ',')))::tsquery AS tsq
            )
            """;

    private static final String KNOWLEDGE_CANDIDATES = """
            , ranked AS (
                SELECT c.id AS chunk_id, ts_rank_cd(l.content_tsv, q.tsq, 1) AS text_rank
                FROM q
                JOIN retrieval.chunk_lexical l ON l.content_tsv @@ q.tsq
                JOIN retrieval.chunk c ON c.id = l.chunk_id
                JOIN retrieval.document d ON d.id = c.document_id
                WHERE q.tsq IS NOT NULL
                  AND c.embedding IS NOT NULL
                  AND c.embedding_model = $3
            """;

    private static final String KNOWLEDGE_SELECT = """
                ORDER BY text_rank DESC, c.id
                LIMIT %s
            )
            SELECT c.id, c.document_id, d.source, d.title, COALESCE(c.metadata ->> 'section', '') AS section,
                   c.chunk_index, c.content, %s AS score,
                   c.source_type, c.external_id,
                   c.metadata ->> 'category' AS category,
                   c.metadata ->> 'category_en' AS category_en,
                   CASE WHEN jsonb_typeof(c.metadata -> 'reference_price') = 'number'
                        THEN (c.metadata ->> 'reference_price')::numeric
                        ELSE NULL END AS reference_price,
                   COALESCE((c.metadata ->> 'stock')::integer, 0) AS stock,
                   COALESCE((c.metadata ->> 'in_stock')::boolean, false) AS in_stock
            FROM ranked r
            JOIN retrieval.chunk c ON c.id = r.chunk_id
            JOIN retrieval.document d ON d.id = c.document_id
            ORDER BY r.text_rank DESC, c.id
            """;

    private static final String PRODUCT_CANDIDATES = """
            , ranked AS (
                SELECT c.id AS chunk_id, ts_rank_cd(l.content_tsv, q.tsq, 1) AS text_rank
                FROM q
                JOIN retrieval.chunk_lexical l ON l.content_tsv @@ q.tsq
                JOIN retrieval.chunk c ON c.id = l.chunk_id
                WHERE q.tsq IS NOT NULL
                  AND c.source_type = 'PRODUCT'
                  AND c.embedding IS NOT NULL
                  AND c.embedding_model = $3
            """;

    private static final String PRODUCT_SELECT = """
                ORDER BY text_rank DESC, c.id
                LIMIT %s
            )
            SELECT c.external_id AS product_id,
                   c.content,
                   %s AS score,
                   c.metadata ->> 'category' AS category,
                   c.metadata ->> 'category_en' AS category_en,
                   CASE WHEN jsonb_typeof(c.metadata -> 'reference_price') = 'number'
                        THEN (c.metadata ->> 'reference_price')::numeric
                        ELSE NULL END AS reference_price,
                   COALESCE((c.metadata ->> 'stock')::integer, 0) AS stock,
                   COALESCE((c.metadata ->> 'in_stock')::boolean, false) AS in_stock
            FROM ranked r
            JOIN retrieval.chunk c ON c.id = r.chunk_id
            ORDER BY r.text_rank DESC, c.id
            """;

    private static final String NO_SIMILARITY = "CAST(0.0 AS double precision)";

    private final R2dbcCancellableSearch search;
    private final RankFusionSettings settings;
    private final List<String> transactionSettings;

    public R2dbcLexicalSearchAdapter(ConnectionFactory connectionFactory, RetrievalHybridProperties properties) {
        this.search = new R2dbcCancellableSearch(connectionFactory);
        this.settings = properties.settings();
        // The branch gives up after its timeout; the database must not keep working on an answer nobody waits for.
        this.transactionSettings = List.of(R2dbcCancellableSearch.statementTimeout(settings.branchTimeout()));
    }

    @Override
    public Mono<List<SearchResult>> searchKnowledge(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria filters) {
        MetadataFilterCriteria criteria = filters == null ? MetadataFilterCriteria.defaultKnowledge() : filters;
        return run(queryVector, Mono.defer(() -> {
            PreparedQuery prepared = knowledgeQuery(query, model, queryVector, candidates, criteria);
            return prepared == null ? Mono.just(List.<SearchResult>of())
                    : search.query(transactionSettings, prepared.sql(), prepared.args(),
                            R2dbcSearchRowMapper::anySource);
        }));
    }

    @Override
    public Mono<List<ProductSearchResult>> searchProducts(String query, String model, float[] queryVector,
            int candidates, MetadataFilterCriteria filters) {
        MetadataFilterCriteria criteria = filters == null ? MetadataFilterCriteria.defaultProduct() : filters;
        return run(queryVector, Mono.defer(() -> {
            PreparedQuery prepared = productQuery(query, model, queryVector, candidates, criteria);
            return prepared == null ? Mono.just(List.<ProductSearchResult>of())
                    : search.query(transactionSettings, prepared.sql(), prepared.args(),
                            R2dbcSearchRowMapper::product);
        }));
    }

    /** Without a query vector (the model is down) the lexical branch still answers; a wrong one is rejected. */
    private static <T> Mono<T> run(float[] queryVector, Mono<T> query) {
        return queryVector == null ? query : R2dbcCancellableSearch.requireDimensions(queryVector, query);
    }

    /** The SQL and arguments of a knowledge search, or {@code null} when the query is empty. */
    PreparedQuery knowledgeQuery(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria criteria) {
        if (query == null || query.isBlank()) {
            return null;
        }
        List<Object> args = baseArguments(query, model, criteria);
        StringBuilder sql = new StringBuilder(QUERY_TERMS).append(KNOWLEDGE_CANDIDATES)
                .append(" AND ").append(R2dbcChunkFilterSql.sourceTypePredicate(criteria.sourceType(), "c."));
        R2dbcChunkFilterSql.append(sql, args, criteria, "c.");
        String limit = R2dbcChunkFilterSql.bind(args, candidates);
        sql.append(KNOWLEDGE_SELECT.formatted(limit, similarity(args, queryVector)));
        return new PreparedQuery(sql.toString(), args);
    }

    /** The SQL and arguments of a product search, or {@code null} when the query is empty. */
    PreparedQuery productQuery(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria criteria) {
        if (query == null || query.isBlank()) {
            return null;
        }
        List<Object> args = baseArguments(query, model, criteria);
        StringBuilder sql = new StringBuilder(QUERY_TERMS).append(PRODUCT_CANDIDATES);
        R2dbcChunkFilterSql.appendProduct(sql, args, criteria, "c.");
        String limit = R2dbcChunkFilterSql.bind(args, candidates);
        sql.append(PRODUCT_SELECT.formatted(limit, similarity(args, queryVector)));
        return new PreparedQuery(sql.toString(), args);
    }

    private List<Object> baseArguments(String query, String model, MetadataFilterCriteria criteria) {
        String bounded = query.length() > settings.maxQueryChars()
                ? query.substring(0, settings.maxQueryChars()) : query;
        boolean catalog = criteria.sourceType() == ChunkSourceType.PRODUCT;
        List<Object> args = new ArrayList<>();
        args.add(bounded);
        args.add(catalog ? String.join(",", settings.catalogIgnoredTerms()) : "");
        args.add(model);
        return args;
    }

    private static String similarity(List<Object> args, float[] queryVector) {
        return queryVector == null ? NO_SIMILARITY
                : "1 - (c.embedding <=> " + R2dbcChunkFilterSql.bind(args, Vector.of(queryVector)) + ")";
    }

    /** A query ready to run; exposed to the tests of the package so they can inspect its plan. */
    record PreparedQuery(String sql, List<Object> args) {
    }
}
