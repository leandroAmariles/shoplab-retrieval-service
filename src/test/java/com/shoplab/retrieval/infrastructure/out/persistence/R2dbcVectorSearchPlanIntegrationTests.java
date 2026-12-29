package com.shoplab.retrieval.infrastructure.out.persistence;

import static com.shoplab.retrieval.support.HybridCorpusFixtures.MODEL;
import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.config.RetrievalSearchProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.support.HybridCorpusFixtures;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import io.r2dbc.proxy.ProxyConnectionFactory;
import io.r2dbc.proxy.core.QueryExecutionInfo;
import io.r2dbc.proxy.listener.ProxyExecutionListener;
import io.r2dbc.spi.ConnectionFactory;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Mono;

/**
 * The plan of the SQL the R2DBC adapters really send, with the values they bind (specs/LAB-139, FR-004). With a handful
 * of rows the planner prefers other plans, so the alternatives are switched off: for HNSW the sequential scan, the
 * bitmap scan and the sort; for GIN, which only works by bitmap scan, only the sequential scan.
 */
class R2dbcVectorSearchPlanIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final List<String> ONLY_INDEX_SCAN = List.of("SET LOCAL enable_seqscan = off",
            "SET LOCAL enable_bitmapscan = off", "SET LOCAL enable_sort = off");
    private static final String KNOWLEDGE_INDEX = "Index Scan using chunk_knowledge_embedding_hnsw_idx";
    private static final String PRODUCT_INDEX = "Index Scan using chunk_product_embedding_hnsw_idx";

    @Autowired
    private ConnectionFactory connectionFactory;

    @Autowired
    private DatabaseClient databaseClient;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();
    private final List<Sent> sent = new CopyOnWriteArrayList<>();
    private R2dbcKnowledgeVectorSearchAdapter knowledge;
    private R2dbcProductVectorSearchAdapter products;

    private record Sent(String sql, List<Object> args) {
    }

    @BeforeEach
    void seed() {
        HybridCorpusFixtures.seed(jdbc);
        ConnectionFactory recording = ProxyConnectionFactory.builder(connectionFactory)
                .listener(new ProxyExecutionListener() {
                    @Override
                    public void beforeQuery(QueryExecutionInfo info) {
                        info.getQueries().stream().filter(query -> !query.getQuery().startsWith("SET")).forEach(
                                query -> sent.add(new Sent(query.getQuery(), query.getBindingsList().get(0)
                                        .getIndexBindings().stream()
                                        .sorted(java.util.Comparator.comparing(binding -> (Integer) binding.getKey()))
                                        .map(binding -> binding.getBoundValue().getValue()).toList())));
                    }
                }).build();
        knowledge = new R2dbcKnowledgeVectorSearchAdapter(recording, databaseClient,
                new RetrievalSearchProperties(null), RetrievalHybridProperties.defaults());
        products = new R2dbcProductVectorSearchAdapter(recording, new RetrievalSearchProperties(null),
                RetrievalHybridProperties.defaults());
    }

    @AfterEach
    void clean() {
        HybridCorpusFixtures.clean(jdbc);
        jdbc.execute("VACUUM retrieval.chunk");
    }

    /**
     * Rows with a vector of one source, so the data looks like the real one: the catalog far bigger than the knowledge
     * base (the partial knowledge index is then cheaper than the full one of {@code V2}, which is still there), or
     * many eligible knowledge chunks (the full-text index is then the selective way in).
     */
    private void fill(String sourceType, int rows) {
        String document = "PRODUCT".equals(sourceType)
                ? "SELECT id FROM retrieval.document WHERE source = 'catalog:olist'"
                : "INSERT INTO retrieval.document (source, title, source_type) "
                        + "VALUES ('lab35-filler.md', 'Relleno', 'KNOWLEDGE') RETURNING id";
        jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content, embedding, embedding_model, "
                + "metadata, source_type, external_id) SELECT ?, 100000 + i, 'relleno ' || md5(i::text), "
                + "(SELECT array_agg(random() - 0.5) FROM generate_series(1, 1024 + i * 0))::public.vector, ?, "
                + "'{}'::jsonb, ?, 'lab35-filler-' || i FROM generate_series(1, ?) AS i",
                jdbc.queryForObject(document, java.util.UUID.class), MODEL, sourceType, rows);
        // An HNSW index does not shrink when rows are deleted: rebuild, so what other tests left does not count.
        jdbc.execute("REINDEX TABLE retrieval.chunk");
        jdbc.execute("VACUUM ANALYZE retrieval.chunk");
        jdbc.execute("ANALYZE retrieval.chunk_lexical");
    }

    private String planOfTheLastQuery(Mono<?> search) {
        sent.clear();
        search.block(TIMEOUT);
        assertThat(sent).hasSize(1);
        return explain(ONLY_INDEX_SCAN, sent.get(0).sql(), sent.get(0).args());
    }

    private String explain(List<String> settings, String sql, List<Object> args) {
        return String.join("\n", new R2dbcCancellableSearch(connectionFactory)
                .query(settings, "EXPLAIN (FORMAT TEXT) " + sql, args, row -> row.get(0, String.class))
                .block(TIMEOUT));
    }

    @Test
    void theKnowledgeSearchesUseThePartialHnswIndexOfTheKnowledgeChunks() {
        float[] query = HybridCorpusFixtures.queryVector();
        fill("PRODUCT", 600);

        assertThat(planOfTheLastQuery(knowledge.search(query, MODEL, 3))).contains(KNOWLEDGE_INDEX);
        assertThat(planOfTheLastQuery(knowledge.search(query, MODEL, 3, new MetadataFilterCriteria(
                ChunkSourceType.KNOWLEDGE, List.of("returns"), "faq", null, null, null, null))))
                .contains(KNOWLEDGE_INDEX);
    }

    @Test
    void theProductSearchesUseThePartialHnswIndexOfTheProductChunks() {
        float[] query = HybridCorpusFixtures.queryVector();
        MetadataFilterCriteria filtered = new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(), null,
                "fashion_shoes", new BigDecimal("1"), new BigDecimal("500"), true);
        jdbc.execute("VACUUM ANALYZE retrieval.chunk");

        assertThat(planOfTheLastQuery(products.searchProducts(query, MODEL, 3))).contains(PRODUCT_INDEX);
        assertThat(planOfTheLastQuery(products.searchProducts(query, MODEL, 3, filtered))).contains(PRODUCT_INDEX);
        assertThat(planOfTheLastQuery(knowledge.search(query, MODEL, 3, MetadataFilterCriteria.defaultProduct())))
                .contains(PRODUCT_INDEX);
    }

    @Test
    void theLexicalBranchUsesTheGinIndex() {
        fill("KNOWLEDGE", 2000);
        R2dbcLexicalSearchAdapter lexical = new R2dbcLexicalSearchAdapter(connectionFactory,
                RetrievalHybridProperties.defaults());
        R2dbcLexicalSearchAdapter.PreparedQuery prepared = lexical.knowledgeQuery("boleto", MODEL,
                HybridCorpusFixtures.queryVector(), 20, MetadataFilterCriteria.defaultKnowledge());

        String plan = explain(List.of("SET LOCAL enable_seqscan = off"), prepared.sql(),
                new ArrayList<>(prepared.args()));

        assertThat(plan).contains("Bitmap Index Scan on chunk_lexical_tsv_gin_idx");
    }
}
