package com.shoplab.retrieval.application.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.shoplab.retrieval.application.port.out.CatalogChunkStorePort;
import com.shoplab.retrieval.application.port.out.CatalogClientPort;
import com.shoplab.retrieval.application.port.out.CatalogMetricsPort;
import com.shoplab.retrieval.config.CatalogProperties;
import com.shoplab.retrieval.domain.model.CatalogProductPage;
import com.shoplab.retrieval.domain.model.CatalogProductSnapshot;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.CatalogSyncSummary;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.domain.service.CatalogTextFormatter;
import com.shoplab.retrieval.shared.exception.BusinessException;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.InMemoryIndexingLock;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class SyncCatalogUseCaseTests {

    private CatalogClientPort catalogClient;
    private CatalogChunkStorePort store;
    private DeterministicEmbeddingPort embedding;
    private InMemoryIndexingLock lock;
    private CatalogTextFormatter formatter;
    private CatalogMetricsPort metrics;
    private CatalogProperties properties;
    private SyncCatalogUseCase useCase;
    private UUID catalogDocId;

    @BeforeEach
    void setup() {
        catalogClient = mock(CatalogClientPort.class);
        store = mock(CatalogChunkStorePort.class);
        embedding = new DeterministicEmbeddingPort("bge-m3");
        lock = new InMemoryIndexingLock();
        formatter = new CatalogTextFormatter(Map.of("fashion_calcados", "Calzado y zapatillas"));
        metrics = mock(CatalogMetricsPort.class);
        properties = new CatalogProperties("http://catalog-service:8080", Duration.ofSeconds(5),
                2, 2, Duration.ofSeconds(90), 5, 1);
        useCase = new SyncCatalogUseCase(catalogClient, store, embedding, lock, formatter, metrics, properties);
        catalogDocId = UUID.randomUUID();
        when(store.findCatalogDocumentId()).thenReturn(Mono.just(catalogDocId));
        when(store.reconcileOrphanRunningRuns(anyString(), anyString())).thenReturn(Mono.just(0));
        when(store.updateSyncProgress(any(), anyInt(), anyInt(), anyInt(), anyInt())).thenReturn(Mono.empty());
        when(store.completeSyncRun(any(), anyInt(), anyInt(), anyInt(), anyInt(), anyInt())).thenReturn(Mono.empty());
        when(store.failSyncRun(any(), anyInt(), anyInt(), anyInt(), anyInt(), anyString(), any()))
                .thenReturn(Mono.empty());
    }

    private static CatalogProductSnapshot product(String id, BigDecimal price) {
        return new CatalogProductSnapshot(id, "fashion_calcados", "fashion_shoes", price, 10, 400, null);
    }

    @Test
    void triggerSyncRejectsNonPositiveMaxProducts() {
        StepVerifier.create(useCase.triggerSync(new CatalogSyncCommand(false, 0)))
                .expectErrorSatisfies(err -> {
                    assertThat(err).isInstanceOf(BusinessException.class);
                    assertThat(((BusinessException) err).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.CATALOG_SYNC_INVALID_PARAMETER);
                })
                .verify();
    }

    @Test
    void triggerSyncRejectsWhenCatalogLockIsHeld() {
        lock.takenByAnotherRun(RetrievalConstants.CATALOG_LOCK_NAME);

        StepVerifier.create(useCase.triggerSync(new CatalogSyncCommand(false, null)))
                .expectErrorSatisfies(err -> {
                    assertThat(err).isInstanceOf(BusinessException.class);
                    assertThat(((BusinessException) err).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.CATALOG_SYNC_ALREADY_RUNNING);
                })
                .verify();
    }

    @Test
    void executeSyncProcessesMultiplePagesSkipsUnchangedAndPrunesStale() {
        String lockOwner = lock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME).block();
        UUID runId = UUID.randomUUID();
        CatalogProductSnapshot p1 = product("p1", new BigDecimal("50.00"));
        CatalogProductSnapshot p2 = product("p2", new BigDecimal("60.00"));
        CatalogProductSnapshot p3 = product("p3", new BigDecimal("70.00"));
        String p2Hash = formatter.format(p2).contentHash();

        when(catalogClient.fetchPage(0, 2)).thenReturn(Mono.just(new CatalogProductPage(List.of(p1, p2), 0, false)));
        when(catalogClient.fetchPage(1, 2)).thenReturn(Mono.just(new CatalogProductPage(List.of(p3), 1, true)));
        when(store.findExistingHashes(List.of("p1", "p2"), "bge-m3")).thenReturn(Mono.just(Map.of("p2", p2Hash)));
        when(store.findExistingHashes(List.of("p3"), "bge-m3")).thenReturn(Mono.just(Map.of()));
        when(store.touchSyncRunId(List.of("p2"), runId)).thenReturn(Mono.just(1));
        when(store.upsertProductChunks(eq(catalogDocId), any(), eq("bge-m3"), eq(runId)))
                .thenAnswer(inv -> Mono.just(((List<?>) inv.getArgument(1)).size()));
        when(store.deleteStaleProducts(runId)).thenReturn(Mono.just(2));

        StepVerifier.create(useCase.executeSync(runId, lockOwner, new CatalogSyncCommand(false, null)))
                .assertNext((CatalogSyncSummary summary) -> {
                    assertThat(summary.status()).isEqualTo(CatalogSyncState.COMPLETED);
                    assertThat(summary.productsRead()).isEqualTo(3);
                    assertThat(summary.indexedCount()).isEqualTo(2);
                    assertThat(summary.unchangedCount()).isEqualTo(1);
                    assertThat(summary.deletedCount()).isEqualTo(2);
                    assertThat(summary.failedCount()).isZero();
                })
                .verifyComplete();

        assertThat(lock.isFree(RetrievalConstants.CATALOG_LOCK_NAME)).isTrue();
        assertThat(embedding.textsEmbedded()).isEqualTo(2);
        verify(store).deleteStaleProducts(runId);
    }

    @Test
    void executeSyncDoesNotPruneWhenMaxProductsCapIsUsed() {
        String lockOwner = lock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME).block();
        UUID runId = UUID.randomUUID();
        CatalogProductSnapshot p1 = product("p1", new BigDecimal("50.00"));
        CatalogProductSnapshot p2 = product("p2", new BigDecimal("60.00"));

        when(catalogClient.fetchPage(0, 2)).thenReturn(Mono.just(new CatalogProductPage(List.of(p1, p2), 0, false)));
        when(store.findExistingHashes(List.of("p1"), "bge-m3")).thenReturn(Mono.just(Map.of()));
        when(store.upsertProductChunks(eq(catalogDocId), any(), eq("bge-m3"), eq(runId))).thenReturn(Mono.just(1));

        StepVerifier.create(useCase.executeSync(runId, lockOwner, new CatalogSyncCommand(false, 1)))
                .assertNext(summary -> {
                    assertThat(summary.status()).isEqualTo(CatalogSyncState.COMPLETED);
                    assertThat(summary.productsRead()).isEqualTo(1);
                    assertThat(summary.indexedCount()).isEqualTo(1);
                    assertThat(summary.deletedCount()).isZero();
                })
                .verifyComplete();

        verify(store, never()).deleteStaleProducts(any());
    }

    @Test
    void executeSyncPreservesExistingIndexAndMarksFailedWhenCatalogClientErrorsMidRun() {
        String lockOwner = lock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME).block();
        UUID runId = UUID.randomUUID();
        CatalogProductSnapshot p1 = product("p1", new BigDecimal("50.00"));

        when(catalogClient.fetchPage(0, 2)).thenReturn(Mono.just(new CatalogProductPage(List.of(p1), 0, false)));
        when(catalogClient.fetchPage(1, 2)).thenReturn(Mono.error(
                ExceptionUtil.technical(ResponseCodeEnum.CATALOG_SERVICE_FAILED, new RuntimeException("503"))));
        when(store.findExistingHashes(List.of("p1"), "bge-m3")).thenReturn(Mono.just(Map.of()));
        when(store.upsertProductChunks(eq(catalogDocId), any(), eq("bge-m3"), eq(runId))).thenReturn(Mono.just(1));
        when(store.findLatestSyncRun()).thenReturn(Mono.just(Optional.of(new CatalogSyncStatus(
                runId, CatalogSyncState.RUNNING, "bge-m3", false, null, 1, 1, 0, 0, 0,
                null, null, Instant.now(), null))));

        StepVerifier.create(useCase.executeSync(runId, lockOwner, new CatalogSyncCommand(false, null)))
                .assertNext(summary -> {
                    assertThat(summary.status()).isEqualTo(CatalogSyncState.FAILED);
                    assertThat(summary.errorCode()).isEqualTo("SLHD_RETR_00011");
                    assertThat(summary.deletedCount()).isZero();
                })
                .verifyComplete();

        verify(store, never()).deleteStaleProducts(any());
        assertThat(lock.isFree(RetrievalConstants.CATALOG_LOCK_NAME)).isTrue();
    }

    @Test
    void forceSyncReembedsEvenWhenHashMatches() {
        String lockOwner = lock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME).block();
        UUID runId = UUID.randomUUID();
        CatalogProductSnapshot p1 = product("p1", new BigDecimal("50.00"));
        String p1Hash = formatter.format(p1).contentHash();

        when(catalogClient.fetchPage(0, 2)).thenReturn(Mono.just(new CatalogProductPage(List.of(p1), 0, true)));
        when(store.findExistingHashes(List.of("p1"), "bge-m3")).thenReturn(Mono.just(Map.of("p1", p1Hash)));
        when(store.upsertProductChunks(eq(catalogDocId), any(), eq("bge-m3"), eq(runId))).thenReturn(Mono.just(1));
        when(store.deleteStaleProducts(runId)).thenReturn(Mono.just(0));

        StepVerifier.create(useCase.executeSync(runId, lockOwner, new CatalogSyncCommand(true, null)))
                .assertNext(summary -> {
                    assertThat(summary.indexedCount()).isEqualTo(1);
                    assertThat(summary.unchangedCount()).isZero();
                })
                .verifyComplete();
    }

    @Test
    void aPageIsNotFetchedUntilThePreviousOneIsStoredAndItsProgressSaved() {
        String lockOwner = lock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME).block();
        UUID runId = UUID.randomUUID();
        AtomicInteger fetchInvocations = new AtomicInteger();
        AtomicInteger pagesFullyStored = new AtomicInteger();
        List<Integer> storedWhenFetched = new CopyOnWriteArrayList<>();
        when(catalogClient.fetchPage(anyInt(), anyInt())).thenAnswer(invocation -> {
            int page = invocation.getArgument(0);
            // Counts the real invocations, not the subscriptions: the Mono must not be built ahead of its turn.
            fetchInvocations.incrementAndGet();
            storedWhenFetched.add(pagesFullyStored.get());
            return Mono.just(new CatalogProductPage(List.of(product("p" + page + "a", BigDecimal.TEN),
                    product("p" + page + "b", BigDecimal.ONE)), page, page == 4));
        });
        when(store.findExistingHashes(any(), eq("bge-m3"))).thenReturn(Mono.just(Map.of()));
        when(store.upsertProductChunks(eq(catalogDocId), any(), eq("bge-m3"), eq(runId)))
                .thenAnswer(inv -> Mono.delay(Duration.ofMillis(30)).thenReturn(((List<?>) inv.getArgument(1)).size()));
        when(store.updateSyncProgress(any(), anyInt(), anyInt(), anyInt(), anyInt()))
                .thenReturn(Mono.fromRunnable(pagesFullyStored::incrementAndGet));
        when(store.deleteStaleProducts(runId)).thenReturn(Mono.just(0));

        StepVerifier.create(useCase.executeSync(runId, lockOwner, new CatalogSyncCommand(false, null)))
                .assertNext(summary -> assertThat(summary.productsRead()).isEqualTo(10))
                .verifyComplete();

        assertThat(fetchInvocations.get()).isEqualTo(5);
        assertThat(storedWhenFetched).as("pages stored when each fetch was invoked").containsExactly(0, 1, 2, 3, 4);
    }

    @Test
    void theLeaseIsRenewedBeforeEveryPageAndBeforeEveryBatchOfEmbeddings() {
        AtomicInteger renewals = new AtomicInteger();
        InMemoryIndexingLock countingLock = new InMemoryIndexingLock() {
            @Override
            public Mono<Boolean> renew(String lockName, String holder) {
                renewals.incrementAndGet();
                return super.renew(lockName, holder);
            }
        };
        useCase = new SyncCatalogUseCase(catalogClient, store, embedding, countingLock, formatter, metrics,
                new CatalogProperties("http://catalog-service:8080", Duration.ofSeconds(5), 5, 2,
                        Duration.ofSeconds(90), 5, 1));
        String lockOwner = countingLock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME).block();
        UUID runId = UUID.randomUUID();
        List<CatalogProductSnapshot> products = List.of(product("p1", BigDecimal.TEN), product("p2", BigDecimal.TEN),
                product("p3", BigDecimal.TEN), product("p4", BigDecimal.TEN), product("p5", BigDecimal.TEN));
        when(catalogClient.fetchPage(0, 5)).thenReturn(Mono.just(new CatalogProductPage(products, 0, true)));
        when(store.findExistingHashes(any(), eq("bge-m3"))).thenReturn(Mono.just(Map.of()));
        when(store.upsertProductChunks(eq(catalogDocId), any(), eq("bge-m3"), eq(runId)))
                .thenAnswer(inv -> Mono.just(((List<?>) inv.getArgument(1)).size()));
        when(store.deleteStaleProducts(runId)).thenReturn(Mono.just(0));

        StepVerifier.create(useCase.executeSync(runId, lockOwner, new CatalogSyncCommand(false, null)))
                .assertNext(summary -> assertThat(summary.indexedCount()).isEqualTo(5))
                .verifyComplete();

        assertThat(renewals.get()).as("1 page + 3 batches of 2, 2 and 1 embeddings").isEqualTo(4);
    }

    @Test
    void theRunStopsWhenTheLeaseIsLostBeforeABatchOfEmbeddings() {
        AtomicInteger renewals = new AtomicInteger();
        InMemoryIndexingLock losingLock = new InMemoryIndexingLock() {
            @Override
            public Mono<Boolean> renew(String lockName, String holder) {
                // The renewal of the page works; the next one, before the first batch, finds the lease taken.
                return renewals.incrementAndGet() == 1 ? super.renew(lockName, holder) : Mono.just(false);
            }
        };
        useCase = new SyncCatalogUseCase(catalogClient, store, embedding, losingLock, formatter, metrics, properties);
        String lockOwner = losingLock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME).block();
        UUID runId = UUID.randomUUID();
        when(catalogClient.fetchPage(0, 2)).thenReturn(Mono.just(new CatalogProductPage(
                List.of(product("p1", BigDecimal.TEN), product("p2", BigDecimal.TEN)), 0, false)));
        when(store.findExistingHashes(any(), eq("bge-m3"))).thenReturn(Mono.just(Map.of()));
        when(store.findLatestSyncRun()).thenReturn(Mono.just(Optional.empty()));

        StepVerifier.create(useCase.executeSync(runId, lockOwner, new CatalogSyncCommand(false, null)))
                .assertNext(summary -> assertThat(summary.status()).isEqualTo(CatalogSyncState.FAILED))
                .verifyComplete();

        assertThat(embedding.textsEmbedded()).as("nothing is embedded without the lease").isZero();
        verify(store, never()).upsertProductChunks(any(), any(), anyString(), any());
        verify(store, never()).deleteStaleProducts(any());
        verify(catalogClient, never()).fetchPage(1, 2);
    }

    @Test
    void theRunStopsAtTheCapInTheMiddleOfTheCatalogWithoutFetchingMorePages() {
        String lockOwner = lock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME).block();
        UUID runId = UUID.randomUUID();
        when(catalogClient.fetchPage(0, 2)).thenReturn(Mono.just(new CatalogProductPage(
                List.of(product("p1", BigDecimal.TEN), product("p2", BigDecimal.TEN)), 0, false)));
        when(catalogClient.fetchPage(1, 2)).thenReturn(Mono.just(new CatalogProductPage(
                List.of(product("p3", BigDecimal.TEN), product("p4", BigDecimal.TEN)), 1, false)));
        when(store.findExistingHashes(any(), eq("bge-m3"))).thenReturn(Mono.just(Map.of()));
        when(store.upsertProductChunks(eq(catalogDocId), any(), eq("bge-m3"), eq(runId)))
                .thenAnswer(inv -> Mono.just(((List<?>) inv.getArgument(1)).size()));

        StepVerifier.create(useCase.executeSync(runId, lockOwner, new CatalogSyncCommand(false, 3)))
                .assertNext(summary -> {
                    assertThat(summary.status()).isEqualTo(CatalogSyncState.COMPLETED);
                    assertThat(summary.productsRead()).isEqualTo(3);
                    assertThat(summary.deletedCount()).isZero();
                })
                .verifyComplete();

        verify(catalogClient, never()).fetchPage(2, 2);
        verify(store, never()).deleteStaleProducts(any());
    }

    @Test
    void aFailingMiddlePageEndsTheRunWithoutFetchingTheNextOnes() {
        String lockOwner = lock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME).block();
        UUID runId = UUID.randomUUID();
        when(catalogClient.fetchPage(0, 2)).thenReturn(Mono.just(new CatalogProductPage(
                List.of(product("p1", BigDecimal.TEN), product("p2", BigDecimal.TEN)), 0, false)));
        when(catalogClient.fetchPage(1, 2)).thenReturn(Mono.error(
                ExceptionUtil.technical(ResponseCodeEnum.CATALOG_SERVICE_FAILED, new RuntimeException("503"))));
        when(store.findExistingHashes(any(), eq("bge-m3"))).thenReturn(Mono.just(Map.of()));
        when(store.upsertProductChunks(eq(catalogDocId), any(), eq("bge-m3"), eq(runId))).thenReturn(Mono.just(2));
        when(store.findLatestSyncRun()).thenReturn(Mono.just(Optional.empty()));

        StepVerifier.create(useCase.executeSync(runId, lockOwner, new CatalogSyncCommand(false, null)))
                .assertNext(summary -> assertThat(summary.status()).isEqualTo(CatalogSyncState.FAILED))
                .verifyComplete();

        verify(catalogClient, never()).fetchPage(2, 2);
        verify(store, never()).deleteStaleProducts(any());
        assertThat(lock.isFree(RetrievalConstants.CATALOG_LOCK_NAME)).isTrue();
    }
}
