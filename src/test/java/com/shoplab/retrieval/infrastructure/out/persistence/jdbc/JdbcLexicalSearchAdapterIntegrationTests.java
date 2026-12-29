package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import static com.shoplab.retrieval.support.HybridCorpusFixtures.BOLETO;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.CARDS;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.METHODS;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.MODEL;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.PERFUME_ID;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.REPETITIVE;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.SHOE_ID;
import static com.shoplab.retrieval.support.HybridCorpusFixtures.SHOE_OUT_ID;
import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.support.HybridCorpusFixtures;
import com.shoplab.retrieval.support.PostgresTest;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/** The full-text branch against real PostgreSQL: exact terms, accents, hostile input, filters and plan (LAB-35). */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"shoplab.persistence.mode=jdbc", "shoplab.retrieval.embedding.auto-index=false"})
@PostgresTest
class JdbcLexicalSearchAdapterIntegrationTests {

    private static final int CANDIDATES = 20;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private JdbcLexicalSearchAdapter adapter;

    @BeforeEach
    void seed() {
        HybridCorpusFixtures.seed(jdbc);
    }

    @AfterEach
    void clean() {
        HybridCorpusFixtures.clean(jdbc);
    }

    private List<SearchResult> knowledge(String query) {
        return adapter.searchKnowledge(query, MODEL, HybridCorpusFixtures.queryVector(), CANDIDATES,
                MetadataFilterCriteria.defaultKnowledge()).block();
    }

    private static List<String> texts(List<SearchResult> results) {
        return results.stream().map(SearchResult::text).toList();
    }

    @Test
    void findsTheChunkThatHoldsTheLiteralTermEvenThoughItsVectorIsFarFromTheQuery() {
        List<SearchResult> results = knowledge("boleto bancário");

        assertThat(texts(results)).containsExactly(BOLETO);
        assertThat(results.getFirst().score()).isBetween(-0.2, 0.2);
    }

    @Test
    void chunksOfAnotherModelOrWithoutEmbeddingNeverAppear() {
        assertThat(texts(knowledge("boleto"))).containsExactly(BOLETO);
    }

    @ParameterizedTest
    @ValueSource(strings = {"devolución", "DEVOLUCIÓN", "devolucion", "DEVOLUCION"})
    void accentsAndCaseDoNotChangeWhatMatches(String query) {
        assertThat(texts(knowledge(query))).containsExactly(REPETITIVE);
    }

    @ParameterizedTest
    @ValueSource(strings = {"a & b | !c :*", "'x", "\\", "<-> ()", "((", "'"})
    void hostileInputIsTextNeverSearchOperatorsAndNeverFails(String query) {
        assertThat(knowledge(query)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"boleto' & ('", "boleto:*", "(boleto)", "'boleto'", "boleto \\ bancário"})
    void theTermsAroundHostileCharactersStillMatch(String query) {
        assertThat(texts(knowledge(query))).containsExactly(BOLETO);
    }

    @Test
    void anExclamationMarkDoesNotExcludeAndAnAmpersandDoesNotRequire() {
        List<SearchResult> results = knowledge("boleto & !pago");

        assertThat(texts(results)).startsWith(BOLETO).contains(METHODS);
    }

    @Test
    void aQueryOfOnlyStopWordsOrPunctuationFindsNothing() {
        assertThat(knowledge("de la")).isEmpty();
        assertThat(knowledge("¿¡?!")).isEmpty();
        assertThat(knowledge("   ")).isEmpty();
        assertThat(knowledge(null)).isEmpty();
    }

    @Test
    void numbersAreTermsLikeAnyOther() {
        assertThat(texts(knowledge("30 días"))).contains(BOLETO);
        assertThat(products("89.90")).extracting(ProductSearchResult::productId).containsExactly(PERFUME_ID);
    }

    @Test
    void theTermsEveryProductTextRepeatsDoNotMatchProducts() {
        assertThat(products("stock precio")).isEmpty();
        assertThat(products("producto catálogo categoría disponibilidad unidades")).isEmpty();
        assertThat(products("stock zapatillas fashion_shoes"))
                .extracting(ProductSearchResult::productId).containsExactlyInAnyOrder(SHOE_ID, SHOE_OUT_ID);
    }

    @Test
    void theScoreIsTheCosineWithTheQueryAndZeroWhenThereIsNoQueryVector() {
        List<SearchResult> withVector = knowledge("tarjetas");
        List<SearchResult> withoutVector = adapter.searchKnowledge("tarjetas", MODEL, null, CANDIDATES,
                MetadataFilterCriteria.defaultKnowledge()).block();

        assertThat(texts(withVector)).containsExactly(CARDS);
        assertThat(withVector.getFirst().score()).isGreaterThan(0.9);
        assertThat(texts(withoutVector)).containsExactly(CARDS);
        assertThat(withoutVector.getFirst().score()).isZero();
    }

    @Test
    void theSameQueryAlwaysGivesTheSameOrder() {
        List<SearchResult> first = knowledge("días plazo");
        List<SearchResult> second = knowledge("días plazo");

        assertThat(second).isEqualTo(first);
        assertThat(first).hasSizeGreaterThan(1);
    }

    @Test
    void theLimitOfCandidatesIsRespected() {
        List<SearchResult> results = adapter.searchKnowledge("días", MODEL, HybridCorpusFixtures.queryVector(), 1,
                MetadataFilterCriteria.defaultKnowledge()).block();

        assertThat(results).hasSize(1);
    }

    @Test
    void aLongQueryIsCutBeforeItIsAnalyzed() {
        String longQuery = "relleno ".repeat(200) + "boleto";

        assertThat(knowledge(longQuery)).isEmpty();
    }

    @Test
    void theCosineIsComputedOnlyForTheCandidatesOfTheInnerQuery() {
        JdbcLexicalSearchAdapter.PreparedQuery prepared = adapter.knowledgeQuery("boleto bancário", MODEL,
                HybridCorpusFixtures.queryVector(), CANDIDATES, MetadataFilterCriteria.defaultKnowledge());

        String sql = prepared.sql();
        assertThat(sql).contains("WITH q AS MATERIALIZED").contains("FROM ranked r");
        assertThat(sql.indexOf("LIMIT :candidates")).isPositive()
                .isLessThan(sql.indexOf("<=> CAST(:queryVector"));
        assertThat(sql.indexOf("chunk_lexical l ON l.content_tsv @@ q.tsq")).isPositive()
                .isLessThan(sql.indexOf("LIMIT :candidates"));
    }

    @Test
    void withoutAQueryVectorTheSqlNeverTouchesTheEmbeddingColumnForTheScore() {
        JdbcLexicalSearchAdapter.PreparedQuery prepared = adapter.knowledgeQuery("boleto", MODEL, null, CANDIDATES,
                MetadataFilterCriteria.defaultKnowledge());

        assertThat(prepared.sql()).doesNotContain("<=>").contains("CAST(0.0 AS double precision) AS score");
        assertThat(prepared.params().hasValue("queryVector")).isFalse();
    }

    @Test
    void anEmptyQueryBuildsNoSqlAtAll() {
        assertThat(adapter.knowledgeQuery("  ", MODEL, null, CANDIDATES, MetadataFilterCriteria.defaultKnowledge()))
                .isNull();
        assertThat(adapter.productQuery(null, MODEL, null, CANDIDATES, MetadataFilterCriteria.defaultProduct()))
                .isNull();
    }

    private List<ProductSearchResult> products(String query) {
        return adapter.searchProducts(query, MODEL, HybridCorpusFixtures.queryVector(), CANDIDATES,
                MetadataFilterCriteria.defaultProduct()).block();
    }
}
