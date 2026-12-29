package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;

/**
 * Metadata filter predicates shared by every query over {@code retrieval.chunk}: the vector searches and the lexical
 * search must filter in exactly the same way for the two branches of a hybrid search to be comparable (specs/LAB-35,
 * specs/LAB-36). Values always travel as named parameters; the only text appended to the SQL is fixed here.
 */
final class ChunkFilterSql {

    private ChunkFilterSql() {
    }

    /**
     * Appends the predicates of {@code criteria} for the chunk table known as {@code chunk} (an alias with its dot,
     * such as {@code "c."}, or an empty string when the table is not aliased). A knowledge search also restricts the
     * parent document, which the query must have joined as {@code d}.
     */
    static void append(StringBuilder sql, MapSqlParameterSource params, MetadataFilterCriteria criteria,
            String chunk) {
        if (criteria.sourceType() == ChunkSourceType.KNOWLEDGE) {
            appendKnowledge(sql, params, criteria, chunk);
            return;
        }
        appendProduct(sql, params, criteria, chunk);
    }

    static void appendKnowledge(StringBuilder sql, MapSqlParameterSource params, MetadataFilterCriteria criteria,
            String chunk) {
        sql.append(" AND d.source_type = 'KNOWLEDGE'");
        if (!criteria.topics().isEmpty()) {
            sql.append(" AND ").append(chunk).append("metadata ->> 'topic' IN (:topics)");
            params.addValue("topics", criteria.topics());
        }
        if (criteria.documentType() != null) {
            sql.append(" AND ").append(chunk).append("metadata ->> 'type' = :documentType");
            params.addValue("documentType", criteria.documentType());
        }
    }

    static void appendProduct(StringBuilder sql, MapSqlParameterSource params, MetadataFilterCriteria criteria,
            String chunk) {
        String metadata = chunk + "metadata";
        if (criteria.category() != null) {
            sql.append(" AND (lower(replace(COALESCE(").append(metadata).append(" ->> 'category', ''), '_', ' ')) = ")
                    .append("lower(replace(:category, '_', ' ')) ")
                    .append("OR lower(replace(COALESCE(").append(metadata)
                    .append(" ->> 'category_en', ''), '_', ' ')) = ")
                    .append("lower(replace(:category, '_', ' ')))");
            params.addValue("category", criteria.category());
        }
        if (criteria.minPrice() != null) {
            sql.append(" AND jsonb_typeof(").append(metadata).append(" -> 'reference_price') = 'number' AND (")
                    .append(metadata).append(" ->> 'reference_price')::numeric >= :minPrice");
            params.addValue("minPrice", criteria.minPrice());
        }
        if (criteria.maxPrice() != null) {
            sql.append(" AND jsonb_typeof(").append(metadata).append(" -> 'reference_price') = 'number' AND (")
                    .append(metadata).append(" ->> 'reference_price')::numeric <= :maxPrice");
            params.addValue("maxPrice", criteria.maxPrice());
        }
        if (criteria.inStock() != null) {
            sql.append(" AND jsonb_typeof(").append(metadata).append(" -> 'in_stock') = 'boolean' AND (")
                    .append(metadata).append(" ->> 'in_stock')::boolean = :inStock");
            params.addValue("inStock", criteria.inStock());
        }
    }
}
