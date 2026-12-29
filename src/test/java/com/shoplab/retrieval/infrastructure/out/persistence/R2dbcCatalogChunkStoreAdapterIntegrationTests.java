package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.EmbeddedProductChunk;
import com.shoplab.retrieval.domain.model.ProductChunkData;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import io.r2dbc.spi.ConnectionFactories;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.test.StepVerifier;

/**
 * The product chunks of the catalog and the sync runs over R2DBC (specs/LAB-138, US4): hashes, upserts in batches of
 * 200 with their vectors, {@code jsonb} and lexical triggers, stale deletion and the whole life of a run.
 */
class R2dbcCatalogChunkStoreAdapterIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final String MODEL = "bge-m3";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private R2dbcCatalogChunkStoreAdapter store;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @BeforeEach
    @AfterEach
    void cleanup() {
        jdbc.update("DELETE FROM retrieval.chunk WHERE source_type = 'PRODUCT'");
        jdbc.update("DELETE FROM retrieval.catalog_sync_run");
        jdbc.execute("VACUUM retrieval.chunk");
    }

    private static EmbeddedProductChunk product(String id, String content, String hash) {
        String metadata = "{\"source_type\":\"product\",\"product_id\":\"" + id + "\",\"category\":\"toys\","
                + "\"reference_price\":19.90,\"in_stock\":true}";
        return new EmbeddedProductChunk(new ProductChunkData(id, content, metadata, hash),
                DeterministicEmbeddingPort.vectorFor(content));
    }

    private static String literal(float[] vector) {
        StringBuilder text = new StringBuilder("[");
        for (int index = 0; index < vector.length; index++) {
            text.append(index == 0 ? "" : ",").append(vector[index]);
        }
        return text.append(']').toString();
    }

    private int products() {
        return jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk WHERE source_type = 'PRODUCT'",
                Integer.class);
    }

    private UUID catalogDocument() {
        return store.findCatalogDocumentId().block(TIMEOUT);
    }

    @Test
    void findsTheCatalogDocumentAndFailsAsTechnicalWhenItIsMissing() {
        UUID id = catalogDocument();
        assertThat(jdbc.queryForObject("SELECT source FROM retrieval.document WHERE id = ?", String.class, id))
                .isEqualTo("catalog:olist");

        jdbc.update("UPDATE retrieval.document SET source = 'catalog:moved' WHERE id = ?", id);
        try {
            StepVerifier.create(store.findCatalogDocumentId())
                    .expectErrorSatisfies(error -> assertThat(((HelpdeskException) error).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.DATABASE_UNAVAILABLE))
                    .verify(TIMEOUT);
        } finally {
            jdbc.update("UPDATE retrieval.document SET source = 'catalog:olist' WHERE id = ?", id);
        }
    }

    @Test
    void upsertsMoreThanOneBatchWithVectorsJsonbAndLexicalRows() {
        List<EmbeddedProductChunk> items = new ArrayList<>();
        for (int index = 0; index < 260; index++) {
            items.add(product("r2cat-" + index, "producto de prueba numero " + index, "hash-" + index));
        }
        UUID run = UUID.randomUUID();

        StepVerifier.create(store.upsertProductChunks(catalogDocument(), items, MODEL, run))
                .expectNext(260).expectComplete().verify(TIMEOUT);

        assertThat(products()).isEqualTo(260);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk WHERE source_type = 'PRODUCT' "
                + "AND embedding IS NOT NULL AND embedding_model = ? AND sync_run_id = ?", Integer.class, MODEL, run))
                .isEqualTo(260);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk WHERE source_type = 'PRODUCT' "
                + "AND metadata @> '{\"category\":\"toys\",\"in_stock\":true}'::jsonb", Integer.class))
                .isEqualTo(260);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk c JOIN retrieval.chunk_lexical l "
                + "ON l.chunk_id = c.id WHERE c.source_type = 'PRODUCT'", Integer.class)).isEqualTo(260);
        for (int index : new int[] {0, 199, 200, 259}) {
            assertThat(jdbc.queryForObject("SELECT embedding = ?::public.vector FROM retrieval.chunk "
                    + "WHERE external_id = ?", Boolean.class, literal(items.get(index).vector()), "r2cat-" + index))
                    .as("vector of product %d", index).isTrue();
        }
    }

    @Test
    void upsertingAgainUpdatesTheRowsAndTheLexicalIndexInsteadOfDuplicatingThem() {
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        store.upsertProductChunks(catalogDocument(), List.of(product("r2cat-a", "zapatillas rojas", "h1")), MODEL,
                first).block(TIMEOUT);

        store.upsertProductChunks(catalogDocument(), List.of(product("r2cat-a", "zapatillas azules", "h2")), MODEL,
                second).block(TIMEOUT);

        assertThat(products()).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT content || '|' || content_hash || '|' || sync_run_id::text "
                + "FROM retrieval.chunk WHERE external_id = 'r2cat-a'", String.class))
                .isEqualTo("zapatillas azules|h2|" + second);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk c JOIN retrieval.chunk_lexical l "
                + "ON l.chunk_id = c.id WHERE c.external_id = 'r2cat-a' AND l.content_tsv @@ to_tsquery('simple', "
                + "'azules')", Integer.class)).isEqualTo(1);
    }

    @Test
    void anEmptyListStoresNothingAndAWrongDimensionIsRejectedWithoutPartialWrites() {
        StepVerifier.create(store.upsertProductChunks(catalogDocument(), List.of(), MODEL, UUID.randomUUID()))
                .expectNext(0).expectComplete().verify(TIMEOUT);

        List<EmbeddedProductChunk> items = List.of(product("r2cat-ok", "bien", "h"),
                new EmbeddedProductChunk(new ProductChunkData("r2cat-bad", "mal", "{}", "h"), new float[1023]));
        StepVerifier.create(store.upsertProductChunks(catalogDocument(), items, MODEL, UUID.randomUUID()))
                .expectErrorSatisfies(error -> assertThat(((HelpdeskException) error).getResponseCode())
                        .isEqualTo(ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH))
                .verify(TIMEOUT);
        assertThat(products()).isZero();
    }

    @Test
    void aFailureInTheSecondBatchUndoesTheFirstOne() {
        List<EmbeddedProductChunk> items = new ArrayList<>();
        for (int index = 0; index < 250; index++) {
            items.add(product("r2cat-tx-" + index, "texto " + index, "h" + index));
        }
        // A NUL is not valid in PostgreSQL text: the chunk 220 fails, in the second batch.
        items.set(220, product("r2cat-tx-220", "texto\u0000malo", "h220"));

        StepVerifier.create(store.upsertProductChunks(catalogDocument(), items, MODEL, UUID.randomUUID()))
                .expectError(HelpdeskException.class).verify(TIMEOUT);

        assertThat(products()).isZero();
    }

    @Test
    void findsTheHashesOfTheProductsAlreadyEmbeddedWithThatModelOnly() {
        store.upsertProductChunks(catalogDocument(), List.of(product("r2cat-h1", "uno", "hash-1"),
                product("r2cat-h2", "dos", "hash-2")), MODEL, UUID.randomUUID()).block(TIMEOUT);
        jdbc.update("UPDATE retrieval.chunk SET embedding_model = 'other-model' WHERE external_id = 'r2cat-h2'");

        StepVerifier.create(store.findExistingHashes(List.of("r2cat-h1", "r2cat-h2", "r2cat-missing"), MODEL))
                .expectNext(Map.of("r2cat-h1", "hash-1")).expectComplete().verify(TIMEOUT);
        StepVerifier.create(store.findExistingHashes(List.of(), MODEL))
                .expectNext(Map.of()).expectComplete().verify(TIMEOUT);
    }

    @Test
    void touchingMarksTheRunOfTheGivenProductsOnly() {
        UUID old = UUID.randomUUID();
        UUID current = UUID.randomUUID();
        store.upsertProductChunks(catalogDocument(), List.of(product("r2cat-t1", "uno", "h1"),
                product("r2cat-t2", "dos", "h2"), product("r2cat-t3", "tres", "h3")), MODEL, old).block(TIMEOUT);

        StepVerifier.create(store.touchSyncRunId(List.of("r2cat-t1", "r2cat-t2"), current))
                .expectNext(2).expectComplete().verify(TIMEOUT);
        StepVerifier.create(store.touchSyncRunId(List.of(), current))
                .expectNext(0).expectComplete().verify(TIMEOUT);

        assertThat(jdbc.queryForList("SELECT external_id FROM retrieval.chunk WHERE sync_run_id = ?",
                String.class, current)).containsExactlyInAnyOrder("r2cat-t1", "r2cat-t2");
    }

    @Test
    void deletesTheProductsThatTheRunDidNotSee() {
        UUID old = UUID.randomUUID();
        UUID current = UUID.randomUUID();
        store.upsertProductChunks(catalogDocument(), List.of(product("r2cat-d1", "uno", "h1"),
                product("r2cat-d2", "dos", "h2")), MODEL, old).block(TIMEOUT);
        store.touchSyncRunId(List.of("r2cat-d1"), current).block(TIMEOUT);

        StepVerifier.create(store.deleteStaleProducts(current)).expectNext(1).expectComplete().verify(TIMEOUT);

        assertThat(jdbc.queryForList("SELECT external_id FROM retrieval.chunk WHERE source_type = 'PRODUCT'",
                String.class)).containsExactly("r2cat-d1");
    }

    @Test
    void aSyncRunGoesFromRunningToCompletedWithItsCounters() {
        UUID run = UUID.randomUUID();

        CatalogSyncStatus created = store.createSyncRun(run, MODEL, new CatalogSyncCommand(true, 500))
                .block(TIMEOUT);

        assertThat(created.runId()).isEqualTo(run);
        assertThat(created.status()).isEqualTo(CatalogSyncState.RUNNING);
        assertThat(created.forceReindex()).isTrue();
        assertThat(created.maxProducts()).isEqualTo(500);
        assertThat(created.embeddingModel()).isEqualTo(MODEL);
        assertThat(created.startedAt()).isNotNull();
        assertThat(created.finishedAt()).isNull();

        store.updateSyncProgress(run, 10, 6, 3, 1).block(TIMEOUT);
        assertThat(store.findLatestSyncRun().block(TIMEOUT)).get().satisfies(status -> {
            assertThat(status.status()).isEqualTo(CatalogSyncState.RUNNING);
            assertThat(status.productsRead()).isEqualTo(10);
            assertThat(status.indexedCount()).isEqualTo(6);
            assertThat(status.unchangedCount()).isEqualTo(3);
            assertThat(status.failedCount()).isEqualTo(1);
        });

        store.completeSyncRun(run, 20, 12, 6, 2, 0).block(TIMEOUT);
        assertThat(store.findLatestSyncRun().block(TIMEOUT)).get().satisfies(status -> {
            assertThat(status.status()).isEqualTo(CatalogSyncState.COMPLETED);
            assertThat(status.productsRead()).isEqualTo(20);
            assertThat(status.deletedCount()).isEqualTo(2);
            assertThat(status.finishedAt()).isNotNull();
        });
    }

    @Test
    void aRunWithoutLimitStoresNoMaxProductsAndAFailureKeepsItsTextOrItsNulls() {
        UUID withText = UUID.randomUUID();
        UUID withoutText = UUID.randomUUID();

        CatalogSyncStatus unlimited = store.createSyncRun(withText, MODEL, new CatalogSyncCommand(false, null))
                .block(TIMEOUT);
        store.failSyncRun(withText, 5, 2, 1, 2, "CATALOG_SERVICE_UNAVAILABLE", "page 3 failed").block(TIMEOUT);
        store.createSyncRun(withoutText, MODEL, new CatalogSyncCommand(false, null)).block(TIMEOUT);
        store.failSyncRun(withoutText, 0, 0, 0, 0, null, null).block(TIMEOUT);

        assertThat(unlimited.maxProducts()).isNull();
        assertThat(unlimited.forceReindex()).isFalse();
        assertThat(jdbc.queryForObject("SELECT status || '|' || error_code || '|' || error_detail || '|' "
                + "|| (finished_at IS NOT NULL) FROM retrieval.catalog_sync_run WHERE run_id = ?", String.class,
                withText)).isEqualTo("FAILED|CATALOG_SERVICE_UNAVAILABLE|page 3 failed|true");
        assertThat(jdbc.queryForObject("SELECT status || '|' || (error_code IS NULL) || '|' "
                + "|| (error_detail IS NULL) FROM retrieval.catalog_sync_run WHERE run_id = ?", String.class,
                withoutText)).isEqualTo("FAILED|true|true");
    }

    @Test
    void thereIsNoLatestRunBeforeTheFirstOneAndTheNewestComesFirst() throws InterruptedException {
        assertThat(store.findLatestSyncRun().block(TIMEOUT)).isEmpty();

        store.createSyncRun(UUID.randomUUID(), MODEL, new CatalogSyncCommand(false, null)).block(TIMEOUT);
        store.completeSyncRun(jdbc.queryForObject("SELECT run_id FROM retrieval.catalog_sync_run", UUID.class), 0,
                0, 0, 0, 0).block(TIMEOUT);
        Thread.sleep(20);
        UUID newest = UUID.randomUUID();
        store.createSyncRun(newest, MODEL, new CatalogSyncCommand(true, 10)).block(TIMEOUT);

        assertThat(store.findLatestSyncRun().block(TIMEOUT)).get()
                .satisfies(status -> assertThat(status.runId()).isEqualTo(newest));
    }

    @Test
    void reconcilingFailsTheRunsLeftRunningByADeadInstance() {
        UUID orphan = UUID.randomUUID();
        UUID done = UUID.randomUUID();
        store.createSyncRun(orphan, MODEL, new CatalogSyncCommand(false, null)).block(TIMEOUT);
        store.createSyncRun(done, MODEL, new CatalogSyncCommand(false, null)).block(TIMEOUT);
        store.completeSyncRun(done, 1, 1, 0, 0, 0).block(TIMEOUT);

        StepVerifier.create(store.reconcileOrphanRunningRuns("CATALOG_SYNC_INTERRUPTED", "instance stopped"))
                .expectNext(1).expectComplete().verify(TIMEOUT);

        assertThat(jdbc.queryForObject("SELECT status || '|' || error_code || '|' || error_detail "
                + "FROM retrieval.catalog_sync_run WHERE run_id = ?", String.class, orphan))
                .isEqualTo("FAILED|CATALOG_SYNC_INTERRUPTED|instance stopped");
        assertThat(jdbc.queryForObject("SELECT status FROM retrieval.catalog_sync_run WHERE run_id = ?",
                String.class, done)).isEqualTo("COMPLETED");
    }

    @Test
    void anUnreachableDatabaseIsATechnicalFailure() {
        var factory = ConnectionFactories.get("r2dbc:postgresql://nobody:nothing@127.0.0.1:1/none?connectTimeout=PT1S");
        R2dbcCatalogChunkStoreAdapter broken = new R2dbcCatalogChunkStoreAdapter(DatabaseClient.create(factory),
                TransactionalOperator.create(new R2dbcTransactionManager(factory)));

        StepVerifier.create(broken.deleteStaleProducts(UUID.randomUUID()))
                .expectErrorSatisfies(error -> assertThat(((HelpdeskException) error).getResponseCode())
                        .isEqualTo(ResponseCodeEnum.DATABASE_UNAVAILABLE))
                .verify(TIMEOUT);
    }
}
