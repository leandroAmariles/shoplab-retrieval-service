package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.application.port.out.CatalogChunkStorePort;
import com.shoplab.retrieval.application.port.out.DocumentCatalogPort;
import com.shoplab.retrieval.application.port.out.EmbeddingStorePort;
import com.shoplab.retrieval.application.port.out.IndexingLockPort;
import com.shoplab.retrieval.application.port.out.KnowledgeBasePort;
import com.shoplab.retrieval.application.port.out.ProductVectorSearchPort;
import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.ChunkEmbedding;
import com.shoplab.retrieval.domain.model.DocumentSummary;
import com.shoplab.retrieval.domain.model.IngestedDocument;
import com.shoplab.retrieval.domain.model.ParsedChunk;
import com.shoplab.retrieval.domain.model.ParsedDocument;
import com.shoplab.retrieval.domain.model.PendingDocument;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.domain.model.enums.DocumentFormat;
import com.shoplab.retrieval.domain.model.enums.IndexScope;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcCatalogChunkStoreAdapter;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcDocumentCatalogAdapter;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcEmbeddingStoreAdapter;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcIndexingLockAdapter;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcKnowledgeBaseAdapter;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcProductVectorSearchAdapter;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcLexicalSearchAdapter;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcKnowledgeVectorSearchAdapter;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.PostgresTest;
import com.shoplab.retrieval.support.SharedPostgres;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * The way back (ADR-0041, specs/LAB-138, US5): {@code shoplab.persistence.mode=jdbc} brings the eight JDBC adapters
 * back with no change of schema, and the default mode boots the way production does, with the connection coming only
 * from {@code spring.datasource.*} and {@code spring.r2dbc.*} (no {@code @ServiceConnection}).
 */
class PersistenceModeRollbackIntegrationTests {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String SOURCE = "test/mode-rollback.md";

    private static final List<Class<?>> JDBC_ADAPTERS = List.of(JdbcKnowledgeBaseAdapter.class,
            JdbcDocumentCatalogAdapter.class, JdbcEmbeddingStoreAdapter.class, JdbcIndexingLockAdapter.class,
            JdbcCatalogChunkStoreAdapter.class, JdbcKnowledgeVectorSearchAdapter.class,
            JdbcProductVectorSearchAdapter.class, JdbcLexicalSearchAdapter.class);
    private static final List<Class<?>> R2DBC_ADAPTERS = List.of(R2dbcKnowledgeBaseAdapter.class,
            R2dbcDocumentCatalogAdapter.class, R2dbcEmbeddingStoreAdapter.class, R2dbcIndexingLockAdapter.class,
            R2dbcCatalogChunkStoreAdapter.class, R2dbcKnowledgeVectorSearchAdapter.class,
            R2dbcProductVectorSearchAdapter.class, R2dbcLexicalSearchAdapter.class);

    /** Mode {@code jdbc}: the eight legacy adapters serve the ports and the R2DBC ones do not exist. */
    @Nested
    @SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
            properties = {"shoplab.persistence.mode=jdbc", "shoplab.retrieval.embedding.auto-index=false"})
    @PostgresTest
    class JdbcMode {

        @Autowired
        private ApplicationContext context;

        @Autowired
        private KnowledgeBasePort knowledgeBase;

        @Autowired
        private EmbeddingStorePort embeddingStore;

        @Autowired
        private DocumentCatalogPort documentCatalog;

        @Autowired
        private IndexingLockPort lock;

        @Autowired
        private CatalogChunkStorePort catalogStore;

        @Autowired
        private KnowledgeVectorSearchPort vectorSearch;

        @Autowired
        private ProductVectorSearchPort productSearch;

        @Autowired
        private LexicalSearchPort lexicalSearch;

        @Autowired
        private JdbcTemplate jdbc;

        @AfterEach
        void clean() {
            jdbc.update("DELETE FROM retrieval.document WHERE source = ?", SOURCE);
            jdbc.update("DELETE FROM retrieval.indexing_lock");
            jdbc.update("DELETE FROM retrieval.catalog_sync_run");
        }

        @Test
        void theEightJdbcAdaptersServeThePortsAndNoR2dbcAdapterExists() {
            JDBC_ADAPTERS.forEach(type -> assertThat(context.getBeanNamesForType(type)).as(type.getSimpleName())
                    .hasSize(1));
            R2DBC_ADAPTERS.forEach(type -> assertThat(context.getBeanNamesForType(type)).as(type.getSimpleName())
                    .isEmpty());
            assertThat(knowledgeBase).isInstanceOf(JdbcKnowledgeBaseAdapter.class);
            assertThat(embeddingStore).isInstanceOf(JdbcEmbeddingStoreAdapter.class);
            assertThat(documentCatalog).isInstanceOf(JdbcDocumentCatalogAdapter.class);
            assertThat(lock).isInstanceOf(JdbcIndexingLockAdapter.class);
            assertThat(catalogStore).isInstanceOf(JdbcCatalogChunkStoreAdapter.class);
            assertThat(vectorSearch).isInstanceOf(JdbcKnowledgeVectorSearchAdapter.class);
            assertThat(productSearch).isInstanceOf(JdbcProductVectorSearchAdapter.class);
            assertThat(lexicalSearch).isInstanceOf(JdbcLexicalSearchAdapter.class);
            assertThat(JDBC_ADAPTERS).allSatisfy(type -> assertThat(type.getPackageName())
                    .endsWith("infrastructure.out.persistence.jdbc"));
        }

        @Test
        void aWholeCycleWorksOnTheSameSchemaWithoutAnyMigration() {
            IngestedDocument stored = knowledgeBase.replaceDocument(new ParsedDocument(SOURCE, "Titulo",
                    DocumentFormat.MARKDOWN,
                    List.of(new ParsedChunk(0, "garantia", "A"), new ParsedChunk(1, "reembolso", "B"))))
                    .block(TIMEOUT);
            PendingDocument pending = embeddingStore.findDocuments(IndexScope.PENDING, "bge-m3")
                    .filter(document -> document.source().equals(SOURCE)).blockFirst(TIMEOUT);
            List<ChunkEmbedding> vectors = pending.chunks().stream().map(chunk -> new ChunkEmbedding(chunk.chunkId(),
                    DeterministicEmbeddingPort.vectorFor(chunk.text()))).toList();

            assertThat(embeddingStore.saveEmbeddings(pending, vectors, "bge-m3").block(TIMEOUT)).isTrue();

            assertThat(documentCatalog.listDocuments().collectList().block(TIMEOUT))
                    .filteredOn(summary -> summary.name().equals(SOURCE)).singleElement()
                    .extracting(DocumentSummary::chunkCount).isEqualTo(2);
            float[] query = DeterministicEmbeddingPort.vectorFor("garantia");
            assertThat(vectorSearch.search(query, "bge-m3", 50).block(TIMEOUT))
                    .extracting(SearchResult::source).contains(SOURCE);
            assertThat(lexicalSearch.searchKnowledge("garantia", "bge-m3", query, 20, null).block(TIMEOUT))
                    .extracting(SearchResult::source).contains(SOURCE);
            assertThat(productSearch.searchProducts(query, "bge-m3", 5).block(TIMEOUT)).isNotNull();
            String owner = lock.tryAcquire("rollback-test").block(TIMEOUT);
            assertThat(owner).isNotBlank();
            assertThat(lock.isHeld("rollback-test").block(TIMEOUT)).isTrue();
            lock.release("rollback-test", owner).block(TIMEOUT);
            UUID run = UUID.randomUUID();
            assertThat(catalogStore.createSyncRun(run, "bge-m3", new CatalogSyncCommand(false, null))
                    .block(TIMEOUT).status()).isEqualTo(CatalogSyncState.RUNNING);
            catalogStore.completeSyncRun(run, 0, 0, 0, 0, 0).block(TIMEOUT);
            assertThat(jdbc.queryForObject("SELECT index_status FROM retrieval.document WHERE id = ?", String.class,
                    stored.documentId())).isEqualTo("INDEXED");
            assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.flyway_schema_history "
                    + "WHERE success = false", Integer.class)).isZero();
        }
    }

    /**
     * The default mode with the wiring of production: no {@code @ServiceConnection}, so {@code DatabaseConfig} migrates
     * from {@code spring.datasource.*} without any {@code DataSource} bean and R2DBC takes {@code spring.r2dbc.*}
     * as they are.
     */
    @Nested
    @SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
            properties = {"shoplab.retrieval.embedding.auto-index=false",
                    "management.endpoint.health.show-components=always"})
    @PostgresTest
    class ProductionWiring {

        @Autowired
        private ApplicationContext context;

        @Autowired
        private DatabaseClient databaseClient;

        private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

        @org.springframework.beans.factory.annotation.Value("${local.server.port}")
        private int port;

        @Test
        void theSchemaIsMigratedTheEightR2dbcAdaptersAreActiveAndThereIsNoDataSource() {
            assertThat(context.getBeanNamesForType(DataSource.class)).isEmpty();
            assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.document", Integer.class)).isNotNull();
            assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.flyway_schema_history WHERE success",
                    Integer.class)).isPositive();
            R2DBC_ADAPTERS.forEach(type -> assertThat(context.getBeanNamesForType(type)).as(type.getSimpleName())
                    .hasSize(1));
            JDBC_ADAPTERS.forEach(type -> assertThat(context.getBeanNamesForType(type)).as(type.getSimpleName())
                    .isEmpty());
            assertThat(databaseClient.sql("SELECT current_setting('search_path') AS path")
                    .map(row -> row.get("path", String.class)).one().block(TIMEOUT)).contains("retrieval");
        }

        @Test
        void readinessIncludesTheReactiveConnectionAndIsUp() {
            WebTestClient.bindToServer().baseUrl("http://localhost:" + port).build()
                    .get().uri("/actuator/health/readiness").exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$.status").isEqualTo("UP")
                    .jsonPath("$.components.r2dbc.status").isEqualTo("UP")
                    .jsonPath("$.components.db").doesNotExist();
        }
    }
}
