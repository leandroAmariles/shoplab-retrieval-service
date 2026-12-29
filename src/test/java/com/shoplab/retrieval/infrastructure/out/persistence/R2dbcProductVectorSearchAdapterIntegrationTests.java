package com.shoplab.retrieval.infrastructure.out.persistence;

import static com.shoplab.retrieval.support.HybridCorpusFixtures.MODEL;
import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.application.port.out.ProductVectorSearchPort;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.HybridCorpusFixtures;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import reactor.test.StepVerifier;

/** The R2DBC vector search over the catalog (specs/LAB-139, ADR-0017, specs/LAB-36). */
class R2dbcProductVectorSearchAdapterIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private ProductVectorSearchPort adapter;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @BeforeEach
    void seed() {
        jdbc.execute("VACUUM retrieval.chunk");
        HybridCorpusFixtures.seed(jdbc);
    }

    @AfterEach
    void clean() {
        HybridCorpusFixtures.clean(jdbc);
    }

    private List<String> ids(String category, String min, String max, Boolean inStock) {
        MetadataFilterCriteria filters = new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(), null,
                category, min == null ? null : new BigDecimal(min), max == null ? null : new BigDecimal(max), inStock);
        return adapter.searchProducts(HybridCorpusFixtures.queryVector(), MODEL, 50, filters).block(TIMEOUT).stream()
                .map(ProductSearchResult::productId).filter(id -> id.startsWith("lab35-")).toList();
    }

    @Test
    void theBeanIsTheR2dbcAdapter() {
        assertThat(adapter).isInstanceOf(R2dbcProductVectorSearchAdapter.class);
    }

    @Test
    void findsTheNearestProductsFirstWithTheirAttributes() {
        List<ProductSearchResult> results = adapter.searchProducts(HybridCorpusFixtures.queryVector(), MODEL, 50)
                .block(TIMEOUT);

        assertThat(results).extracting(ProductSearchResult::productId).containsSubsequence(
                HybridCorpusFixtures.SHOE_ID, HybridCorpusFixtures.SHOE_OUT_ID, HybridCorpusFixtures.PERFUME_ID);
        assertThat(results).filteredOn(product -> product.productId().equals(HybridCorpusFixtures.SHOE_ID))
                .singleElement().satisfies(shoe -> {
                    assertThat(shoe.categoryEn()).isEqualTo("fashion_shoes");
                    assertThat(shoe.referencePrice()).isEqualByComparingTo("129.90");
                    assertThat(shoe.stock()).isEqualTo(15);
                    assertThat(shoe.inStock()).isTrue();
                });
    }

    @Test
    void appliesCategoryPriceAndStockFilters() {
        assertThat(ids("Fashion Shoes", null, null, null)).containsExactlyInAnyOrder(HybridCorpusFixtures.SHOE_ID,
                HybridCorpusFixtures.SHOE_OUT_ID);
        assertThat(ids(null, "99.00", "99.00", null)).containsExactly(HybridCorpusFixtures.SHOE_OUT_ID);
        assertThat(ids(null, null, "89.89", null)).isEmpty();
        assertThat(ids("fashion_shoes", null, null, false)).containsExactly(HybridCorpusFixtures.SHOE_OUT_ID);
    }

    @Test
    void aProductWithoutANumericPriceIsOutOfEveryPriceRange() {
        jdbc.update("UPDATE retrieval.chunk SET metadata = metadata || '{\"reference_price\":\"n/a\"}'::jsonb "
                + "WHERE external_id = ?", HybridCorpusFixtures.SHOE_ID);

        assertThat(ids(null, "1", null, null)).doesNotContain(HybridCorpusFixtures.SHOE_ID);
        assertThat(ids(null, null, "100000", null)).doesNotContain(HybridCorpusFixtures.SHOE_ID);
        assertThat(ids("fashion_shoes", null, null, null)).contains(HybridCorpusFixtures.SHOE_ID);
    }

    @Test
    void aVectorOfTheWrongSizeIsRejected() {
        StepVerifier.create(adapter.searchProducts(new float[3], MODEL, 3))
                .expectErrorMatches(error -> R2dbcSearchTestSupport.isCode(error,
                        ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH))
                .verify(TIMEOUT);
    }
}
