package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.out.blocking.BlockingCalls;
import java.util.List;
import java.util.Objects;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * The full-text branch of the hybrid search over {@code retrieval.chunk_lexical} (specs/LAB-35, research D-3 and D-6).
 *
 * <p>The terms of the query are obtained with PostgreSQL's own parser, the one that indexed the text, and joined with
 * OR as quoted literals: nothing the user typed is ever read as a search operator. The query has two levels: the inner
 * one finds and ranks the matching chunks under the same eligibility and filters as the vector branch; the outer one
 * computes the cosine similarity only for the few candidates that survive.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "jdbc")
public class JdbcLexicalSearchAdapter implements LexicalSearchPort {

    private static final String QUERY_TERMS = """
            WITH q AS MATERIALIZED (
                SELECT (SELECT string_agg('''' || replace(replace(term, '\\', '\\\\'), '''', '''''') || '''', ' | ')
                        FROM unnest(tsvector_to_array(to_tsvector('retrieval.shoplab_fts'::regconfig,
                                                                  retrieval.lexical_normalize(CAST(:query AS text)))))
                             AS term
                        WHERE term <> ALL (string_to_array(CAST(:ignoredTerms AS text), ',')))::tsquery AS tsq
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
                  AND c.source_type = :sourceType
                  AND c.embedding IS NOT NULL
                  AND c.embedding_model = :embeddingModel
            """;

    private static final String KNOWLEDGE_SELECT = """
                ORDER BY text_rank DESC, c.id
                LIMIT :candidates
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
                  AND c.embedding_model = :embeddingModel
            """;

    private static final String PRODUCT_SELECT = """
                ORDER BY text_rank DESC, c.id
                LIMIT :candidates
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

    private static final String COSINE = "1 - (c.embedding <=> CAST(:queryVector AS public.vector))";
    private static final String NO_SIMILARITY = "CAST(0.0 AS double precision)";

    private final NamedParameterJdbcTemplate jdbc;
    private final RankFusionSettings settings;

    public JdbcLexicalSearchAdapter(JdbcTemplate jdbc, RetrievalHybridProperties properties) {
        this.settings = properties.settings();
        JdbcTemplate bounded = new JdbcTemplate(
                Objects.requireNonNull(jdbc.getDataSource(), "the lexical search needs a data source"));
        // The branch gives up after its timeout; the database must not keep working on an answer nobody waits for.
        bounded.setQueryTimeout((int) Math.max(1, settings.branchTimeout().toSeconds()
                + (settings.branchTimeout().toMillisPart() > 0 ? 1 : 0)));
        this.jdbc = new NamedParameterJdbcTemplate(bounded);
    }

    @Override
    public Mono<List<SearchResult>> searchKnowledge(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria filters) {
        MetadataFilterCriteria criteria = filters == null ? MetadataFilterCriteria.defaultKnowledge() : filters;
        return BlockingCalls.call(() -> {
            PreparedQuery prepared = knowledgeQuery(query, model, queryVector, candidates, criteria);
            if (prepared == null) {
                return List.<SearchResult>of();
            }
            return jdbc.query(prepared.sql(), prepared.params(),
                    (rs, row) -> JdbcKnowledgeVectorSearchAdapter.mapFilteredSearchResult(rs));
        }).onErrorMap(JdbcLexicalSearchAdapter::isDatabaseFailure, JdbcLexicalSearchAdapter::unavailable);
    }

    @Override
    public Mono<List<ProductSearchResult>> searchProducts(String query, String model, float[] queryVector,
            int candidates, MetadataFilterCriteria filters) {
        MetadataFilterCriteria criteria = filters == null ? MetadataFilterCriteria.defaultProduct() : filters;
        return BlockingCalls.call(() -> {
            PreparedQuery prepared = productQuery(query, model, queryVector, candidates, criteria);
            if (prepared == null) {
                return List.<ProductSearchResult>of();
            }
            return jdbc.query(prepared.sql(), prepared.params(),
                    (rs, row) -> JdbcProductVectorSearchAdapter.mapSearchResult(rs));
        }).onErrorMap(JdbcLexicalSearchAdapter::isDatabaseFailure, JdbcLexicalSearchAdapter::unavailable);
    }

    /** The SQL and parameters of a knowledge search, or {@code null} when the query is empty. */
    PreparedQuery knowledgeQuery(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria criteria) {
        MapSqlParameterSource params = baseParameters(query, model, queryVector, candidates, criteria);
        if (params == null) {
            return null;
        }
        params.addValue("sourceType", criteria.sourceType().name());
        StringBuilder sql = new StringBuilder(QUERY_TERMS).append(KNOWLEDGE_CANDIDATES);
        ChunkFilterSql.append(sql, params, criteria, "c.");
        sql.append(KNOWLEDGE_SELECT.formatted(queryVector == null ? NO_SIMILARITY : COSINE));
        return new PreparedQuery(sql.toString(), params);
    }

    /** The SQL and parameters of a product search, or {@code null} when the query is empty. */
    PreparedQuery productQuery(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria criteria) {
        MapSqlParameterSource params = baseParameters(query, model, queryVector, candidates, criteria);
        if (params == null) {
            return null;
        }
        StringBuilder sql = new StringBuilder(QUERY_TERMS).append(PRODUCT_CANDIDATES);
        ChunkFilterSql.appendProduct(sql, params, criteria, "c.");
        sql.append(PRODUCT_SELECT.formatted(queryVector == null ? NO_SIMILARITY : COSINE));
        return new PreparedQuery(sql.toString(), params);
    }

    private MapSqlParameterSource baseParameters(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria criteria) {
        if (query == null || query.isBlank()) {
            return null;
        }
        String bounded = query.length() > settings.maxQueryChars()
                ? query.substring(0, settings.maxQueryChars()) : query;
        boolean catalog = criteria.sourceType() == ChunkSourceType.PRODUCT;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("query", bounded)
                .addValue("ignoredTerms", catalog ? String.join(",", settings.catalogIgnoredTerms()) : "")
                .addValue("embeddingModel", model)
                .addValue("candidates", candidates);
        if (queryVector != null) {
            params.addValue("queryVector", VectorLiteral.of(queryVector));
        }
        return params;
    }

    private static boolean isDatabaseFailure(Throwable error) {
        return error instanceof DataAccessException;
    }

    private static Throwable unavailable(Throwable error) {
        return ExceptionUtil.technical(ResponseCodeEnum.DATABASE_UNAVAILABLE, error);
    }

    /** A query ready to run; exposed to the tests of the package so they can inspect its plan. */
    record PreparedQuery(String sql, MapSqlParameterSource params) {
    }
}
