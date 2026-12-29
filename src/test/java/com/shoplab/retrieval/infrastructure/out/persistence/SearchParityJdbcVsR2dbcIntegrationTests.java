package com.shoplab.retrieval.infrastructure.out.persistence;

import static com.shoplab.retrieval.support.HybridCorpusFixtures.MODEL;
import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.application.port.out.ProductVectorSearchPort;
import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcKnowledgeVectorSearchAdapter;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcLexicalSearchAdapter;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcProductVectorSearchAdapter;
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
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The same data and the same queries over both persistence modes give the same results, in the same order and with the
 * same scores (specs/LAB-139, US4). The branches of a hybrid search are what the use case fuses, so equal branches give
 * equal fusions.
 */
class SearchParityJdbcVsR2dbcIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private KnowledgeVectorSearchPort knowledge;

    @Autowired
    private ProductVectorSearchPort products;

    @Autowired
    private LexicalSearchPort lexical;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();
    private final TransactionTemplate transaction =
            new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));

    @BeforeEach
    void seed() {
        jdbc.execute("VACUUM retrieval.chunk");
        HybridCorpusFixtures.seed(jdbc);
    }

    @AfterEach
    void clean() {
        HybridCorpusFixtures.clean(jdbc);
    }

    private static List<MetadataFilterCriteria> knowledgeFilters() {
        return List.of(MetadataFilterCriteria.defaultKnowledge(), knowledge(List.of("returns", "shipping"), null),
                knowledge(List.of(), "faq"), knowledge(List.of("payments"), "policy"),
                MetadataFilterCriteria.defaultProduct(), product("fashion shoes", "90", "200", true));
    }

    private static List<MetadataFilterCriteria> productFilters() {
        return List.of(MetadataFilterCriteria.defaultProduct(), product("fashion_shoes", null, null, null),
                product(null, "90", null, null), product(null, null, "99", null), product(null, null, null, false),
                product("perfumaria", "1", "1000", true));
    }

    private static MetadataFilterCriteria knowledge(List<String> topics, String type) {
        return new MetadataFilterCriteria(ChunkSourceType.KNOWLEDGE, topics, type, null, null, null, null);
    }

    private static MetadataFilterCriteria product(String category, String min, String max, Boolean inStock) {
        return new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(), null, category,
                min == null ? null : new BigDecimal(min), max == null ? null : new BigDecimal(max), inStock);
    }

    @Test
    void theKnowledgeVectorSearchGivesTheSameResults() {
        JdbcKnowledgeVectorSearchAdapter legacy = new JdbcKnowledgeVectorSearchAdapter(jdbc, transaction);
        float[] query = HybridCorpusFixtures.queryVector();

        assertThat(knowledge.search(query, MODEL, 20).block(TIMEOUT))
                .isNotEmpty().isEqualTo(legacy.search(query, MODEL, 20).block(TIMEOUT));
        knowledgeFilters().forEach(filters -> assertThat(knowledge.search(query, MODEL, 20, filters).block(TIMEOUT))
                .as("%s", filters).isEqualTo(legacy.search(query, MODEL, 20, filters).block(TIMEOUT)));
        assertThat(knowledge.hasChunksFromOtherModels(MODEL).block(TIMEOUT))
                .isEqualTo(legacy.hasChunksFromOtherModels(MODEL).block(TIMEOUT));
    }

    @Test
    void theProductVectorSearchGivesTheSameResults() {
        JdbcProductVectorSearchAdapter legacy = new JdbcProductVectorSearchAdapter(jdbc, transaction);
        float[] query = HybridCorpusFixtures.queryVector();

        assertThat(products.searchProducts(query, MODEL, 20).block(TIMEOUT))
                .isNotEmpty().isEqualTo(legacy.searchProducts(query, MODEL, 20).block(TIMEOUT));
        productFilters().forEach(filters -> assertThat(
                products.searchProducts(query, MODEL, 20, filters).block(TIMEOUT)).as("%s", filters)
                .isEqualTo(legacy.searchProducts(query, MODEL, 20, filters).block(TIMEOUT)));
    }

    @Test
    void theLexicalBranchGivesTheSameResultsWithAndWithoutVector() {
        JdbcLexicalSearchAdapter legacy = new JdbcLexicalSearchAdapter(jdbc, RetrievalHybridProperties.defaults());
        float[] query = HybridCorpusFixtures.queryVector();

        for (float[] vector : new float[][] {query, null}) {
            for (String text : List.of("boleto bancário 30 días", "devolución plazo", "fashion shoes", "envío")) {
                knowledgeFilters().forEach(filters -> assertThat(
                        lexical.searchKnowledge(text, MODEL, vector, 20, filters).block(TIMEOUT))
                        .as("%s %s", text, filters)
                        .isEqualTo(legacy.searchKnowledge(text, MODEL, vector, 20, filters).block(TIMEOUT)));
                productFilters().forEach(filters -> assertThat(
                        lexical.searchProducts(text, MODEL, vector, 20, filters).block(TIMEOUT))
                        .as("%s %s", text, filters)
                        .isEqualTo(legacy.searchProducts(text, MODEL, vector, 20, filters).block(TIMEOUT)));
            }
        }
    }
}
