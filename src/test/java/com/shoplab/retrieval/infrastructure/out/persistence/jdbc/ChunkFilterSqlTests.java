package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;

/** The predicates every query over chunks shares, with the alias of the table the caller uses (specs/LAB-35). */
class ChunkFilterSqlTests {

    @Test
    void aKnowledgeCriteriaRestrictsTheDocumentAndFiltersTopicsAndTypeThroughTheAlias() {
        MetadataFilterCriteria criteria = new MetadataFilterCriteria(ChunkSourceType.KNOWLEDGE,
                List.of("shipping", "returns"), "policy", null, null, null, null);
        StringBuilder sql = new StringBuilder();
        MapSqlParameterSource params = new MapSqlParameterSource();

        ChunkFilterSql.append(sql, params, criteria, "c.");

        assertThat(sql.toString()).isEqualTo(" AND d.source_type = 'KNOWLEDGE'"
                + " AND c.metadata ->> 'topic' IN (:topics) AND c.metadata ->> 'type' = :documentType");
        assertThat(params.getValue("topics")).isEqualTo(List.of("shipping", "returns"));
        assertThat(params.getValue("documentType")).isEqualTo("policy");
    }

    @Test
    void aPlainKnowledgeCriteriaOnlyRestrictsTheDocument() {
        StringBuilder sql = new StringBuilder();

        ChunkFilterSql.append(sql, new MapSqlParameterSource(), MetadataFilterCriteria.defaultKnowledge(), "c.");

        assertThat(sql.toString()).isEqualTo(" AND d.source_type = 'KNOWLEDGE'");
    }

    @Test
    void aProductCriteriaFiltersCategoryPriceAndStockWithGuardsOnTheJsonType() {
        MetadataFilterCriteria criteria = new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(), null,
                "fashion_shoes", new BigDecimal("10.00"), new BigDecimal("99.90"), true);
        StringBuilder sql = new StringBuilder();
        MapSqlParameterSource params = new MapSqlParameterSource();

        ChunkFilterSql.append(sql, params, criteria, "c.");

        assertThat(sql.toString())
                .contains("lower(replace(COALESCE(c.metadata ->> 'category', ''), '_', ' ')) = "
                        + "lower(replace(:category, '_', ' '))")
                .contains("lower(replace(COALESCE(c.metadata ->> 'category_en', ''), '_', ' ')) = "
                        + "lower(replace(:category, '_', ' '))")
                .contains("jsonb_typeof(c.metadata -> 'reference_price') = 'number' "
                        + "AND (c.metadata ->> 'reference_price')::numeric >= :minPrice")
                .contains("(c.metadata ->> 'reference_price')::numeric <= :maxPrice")
                .contains("jsonb_typeof(c.metadata -> 'in_stock') = 'boolean' "
                        + "AND (c.metadata ->> 'in_stock')::boolean = :inStock");
        assertThat(params.getValue("category")).isEqualTo("fashion_shoes");
        assertThat(params.getValue("minPrice")).isEqualTo(new BigDecimal("10.00"));
        assertThat(params.getValue("maxPrice")).isEqualTo(new BigDecimal("99.90"));
        assertThat(params.getValue("inStock")).isEqualTo(true);
    }

    @Test
    void anUnaliasedTableUsesTheBareMetadataColumn() {
        MetadataFilterCriteria criteria = new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(), null,
                null, new BigDecimal("5"), null, false);
        StringBuilder sql = new StringBuilder();

        ChunkFilterSql.appendProduct(sql, new MapSqlParameterSource(), criteria, "");

        assertThat(sql.toString()).isEqualTo(" AND jsonb_typeof(metadata -> 'reference_price') = 'number' "
                + "AND (metadata ->> 'reference_price')::numeric >= :minPrice"
                + " AND jsonb_typeof(metadata -> 'in_stock') = 'boolean' "
                + "AND (metadata ->> 'in_stock')::boolean = :inStock");
    }

    @Test
    void aCriteriaWithoutFiltersAppendsNothingForProducts() {
        StringBuilder sql = new StringBuilder();

        ChunkFilterSql.append(sql, new MapSqlParameterSource(), MetadataFilterCriteria.defaultProduct(), "c.");

        assertThat(sql.toString()).isEmpty();
    }
}
