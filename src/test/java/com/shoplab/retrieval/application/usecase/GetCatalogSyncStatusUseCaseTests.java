package com.shoplab.retrieval.application.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.shoplab.retrieval.application.port.out.CatalogChunkStorePort;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.InMemoryIndexingLock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class GetCatalogSyncStatusUseCaseTests {

    private CatalogChunkStorePort store;
    private InMemoryIndexingLock lock;
    private DeterministicEmbeddingPort embedding;
    private GetCatalogSyncStatusUseCase useCase;

    @BeforeEach
    void setup() {
        store = mock(CatalogChunkStorePort.class);
        lock = new InMemoryIndexingLock();
        embedding = new DeterministicEmbeddingPort("bge-m3");
        useCase = new GetCatalogSyncStatusUseCase(store, lock, embedding);
    }

    @Test
    void returnsIdleWhenNoRunExists() {
        when(store.findLatestSyncRun()).thenReturn(Mono.just(Optional.empty()));

        StepVerifier.create(useCase.getStatus())
                .assertNext(status -> {
                    assertThat(status.status()).isEqualTo(CatalogSyncState.IDLE);
                    assertThat(status.embeddingModel()).isEqualTo("bge-m3");
                    assertThat(status.productsRead()).isZero();
                })
                .verifyComplete();
    }

    @Test
    void reconcilesOrphanRunningRunWhenLockIsFree() {
        UUID runId = UUID.randomUUID();
        CatalogSyncStatus orphan = new CatalogSyncStatus(runId, CatalogSyncState.RUNNING, "bge-m3",
                false, null, 200, 150, 50, 0, 0, null, null, Instant.now(), null);
        CatalogSyncStatus failed = new CatalogSyncStatus(runId, CatalogSyncState.FAILED, "bge-m3",
                false, null, 200, 150, 50, 0, 0, RetrievalConstants.CATALOG_SYNC_INTERRUPTED_CODE,
                "Catalog synchronization lock expired before completion", Instant.now(), Instant.now());

        when(store.findLatestSyncRun())
                .thenReturn(Mono.just(Optional.of(orphan)))
                .thenReturn(Mono.just(Optional.of(failed)));
        when(store.reconcileOrphanRunningRuns(anyString(), anyString())).thenReturn(Mono.just(1));

        StepVerifier.create(useCase.getStatus())
                .assertNext(status -> {
                    assertThat(status.status()).isEqualTo(CatalogSyncState.FAILED);
                    assertThat(status.errorCode()).isEqualTo(RetrievalConstants.CATALOG_SYNC_INTERRUPTED_CODE);
                })
                .verifyComplete();

        verify(store).reconcileOrphanRunningRuns(anyString(), anyString());
    }

    @Test
    void keepsRunningStatusWhileLockIsActive() {
        lock.takenByAnotherRun(RetrievalConstants.CATALOG_LOCK_NAME);
        UUID runId = UUID.randomUUID();
        CatalogSyncStatus running = new CatalogSyncStatus(runId, CatalogSyncState.RUNNING, "bge-m3",
                false, null, 200, 100, 100, 0, 0, null, null, Instant.now(), null);
        when(store.findLatestSyncRun()).thenReturn(Mono.just(Optional.of(running)));

        StepVerifier.create(useCase.getStatus())
                .assertNext(status -> assertThat(status.status()).isEqualTo(CatalogSyncState.RUNNING))
                .verifyComplete();

        verify(store, never()).reconcileOrphanRunningRuns(anyString(), anyString());
    }
}
