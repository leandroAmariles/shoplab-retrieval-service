package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import java.util.List;

/**
 * Metadata filter predicates shared by every R2DBC query over {@code retrieval.chunk}: the vector searches and the
 * lexical search must filter in exactly the same way for the two branches of a hybrid search to be comparable
 * (ADR-0017, specs/LAB-36). Values travel as positional parameters ({@code $n}, the position of the value in the list of
 * arguments); the only text appended to the SQL is fixed here.
 */
final class R2dbcChunkFilterSql {

    private R2dbcChunkFilterSql() {
    }

    /**
     * The {@code source_type} literal of the chunk table. It comes from the enum, never from the user: as a parameter,
     * a generic plan could not prove the predicate of the partial HNSW indexes.
     */
    static String sourceTypePredicate(ChunkSourceType sourceType, String chunk) {
        return chunk + "source_type = '" + sourceType.name() + "'";
    }

    /** Adds an argument and returns its placeholder. */
    static String bind(List<Object> args, Object value) {
        args.add(value);
        return "$" + args.size();
    }

    /**
     * Appends the predicates of {@code criteria} for the chunk table known as {@code chunk} (an alias with its dot, or
     * an empty string). A knowledge search also restricts the parent document, joined by the query as {@code d}.
     */
    static void append(StringBuilder sql, List<Object> args, MetadataFilterCriteria criteria, String chunk) {
        if (criteria.sourceType() == ChunkSourceType.KNOWLEDGE) {
            appendKnowledge(sql, args, criteria, chunk);
            return;
        }
        appendProduct(sql, args, criteria, chunk);
    }

    private static void appendKnowledge(StringBuilder sql, List<Object> args, MetadataFilterCriteria criteria,
            String chunk) {
        sql.append(" AND d.source_type = 'KNOWLEDGE'");
        if (!criteria.topics().isEmpty()) {
            sql.append(" AND ").append(chunk).append("metadata ->> 'topic' = ANY(")
                    .append(bind(args, criteria.topics().toArray(String[]::new))).append(')');
        }
        if (criteria.documentType() != null) {
            sql.append(" AND ").append(chunk).append("metadata ->> 'type' = ")
                    .append(bind(args, criteria.documentType()));
        }
    }

    static void appendProduct(StringBuilder sql, List<Object> args, MetadataFilterCriteria criteria, String chunk) {
        String metadata = chunk + "metadata";
        if (criteria.category() != null) {
            String category = bind(args, criteria.category());
            sql.append(" AND (lower(replace(COALESCE(").append(metadata).append(" ->> 'category', ''), '_', ' ')) = ")
                    .append("lower(replace(").append(category).append(", '_', ' ')) ")
                    .append("OR lower(replace(COALESCE(").append(metadata)
                    .append(" ->> 'category_en', ''), '_', ' ')) = ")
                    .append("lower(replace(").append(category).append(", '_', ' ')))");
        }
        if (criteria.minPrice() != null) {
            sql.append(" AND jsonb_typeof(").append(metadata).append(" -> 'reference_price') = 'number' AND (")
                    .append(metadata).append(" ->> 'reference_price')::numeric >= ")
                    .append(bind(args, criteria.minPrice()));
        }
        if (criteria.maxPrice() != null) {
            sql.append(" AND jsonb_typeof(").append(metadata).append(" -> 'reference_price') = 'number' AND (")
                    .append(metadata).append(" ->> 'reference_price')::numeric <= ")
                    .append(bind(args, criteria.maxPrice()));
        }
        if (criteria.inStock() != null) {
            sql.append(" AND jsonb_typeof(").append(metadata).append(" -> 'in_stock') = 'boolean' AND (")
                    .append(metadata).append(" ->> 'in_stock')::boolean = ").append(bind(args, criteria.inStock()));
        }
    }
}
