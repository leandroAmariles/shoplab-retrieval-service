package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class R2dbcChunkFilterSqlTests {

    @Test
    void theSourceTypeIsALiteralOfTheEnum() {
        assertThat(R2dbcChunkFilterSql.sourceTypePredicate(ChunkSourceType.PRODUCT, "c."))
                .isEqualTo("c.source_type = 'PRODUCT'");
    }

    @Test
    void knowledgeFiltersBindTheTopicsAsAnArray() {
        List<Object> args = new ArrayList<>(List.of("already-bound"));
        StringBuilder sql = new StringBuilder();

        R2dbcChunkFilterSql.append(sql, args, new MetadataFilterCriteria(ChunkSourceType.KNOWLEDGE,
                List.of("returns", "shipping"), "faq", null, null, null, null), "c.");

        assertThat(sql.toString()).isEqualTo(" AND d.source_type = 'KNOWLEDGE' AND c.metadata ->> 'topic' = ANY($2)"
                + " AND c.metadata ->> 'type' = $3");
        assertThat(args).hasSize(3);
        assertThat((String[]) args.get(1)).containsExactly("returns", "shipping");
        assertThat(args.get(2)).isEqualTo("faq");
    }

    @Test
    void productFiltersGuardTheTypesAndNumberTheirParameters() {
        List<Object> args = new ArrayList<>();
        StringBuilder sql = new StringBuilder();

        R2dbcChunkFilterSql.append(sql, args, new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(), null,
                "fashion shoes", new BigDecimal("10"), new BigDecimal("20"), true), "");

        assertThat(sql.toString()).contains("lower(replace($1, '_', ' '))", "jsonb_typeof(metadata -> "
                + "'reference_price') = 'number'", ">= $2", "<= $3", "jsonb_typeof(metadata -> 'in_stock') = "
                + "'boolean'", "::boolean = $4").doesNotContain("fashion", "d.source_type");
        assertThat(args).containsExactly("fashion shoes", new BigDecimal("10"), new BigDecimal("20"), true);
    }

    @Test
    void noFilterAddsNothingButTheDocumentRestriction() {
        List<Object> args = new ArrayList<>();
        StringBuilder sql = new StringBuilder();

        R2dbcChunkFilterSql.append(sql, args, MetadataFilterCriteria.defaultKnowledge(), "c.");

        assertThat(sql.toString()).isEqualTo(" AND d.source_type = 'KNOWLEDGE'");
        assertThat(args).isEmpty();
    }
}
