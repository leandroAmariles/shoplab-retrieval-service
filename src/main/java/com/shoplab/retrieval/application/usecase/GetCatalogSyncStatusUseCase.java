package com.shoplab.retrieval.application.usecase;

import com.shoplab.retrieval.application.port.in.GetCatalogSyncStatusServicePort;
import com.shoplab.retrieval.application.port.out.CatalogChunkStorePort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.application.port.out.IndexingLockPort;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/** Reads catalog synchronization status and reconciles orphan RUNNING rows if the lock lease expired. */
@Service
public class GetCatalogSyncStatusUseCase implements GetCatalogSyncStatusServicePort {

    private final CatalogChunkStorePort store;
    private final IndexingLockPort indexingLock;
    private final EmbeddingPort embedding;

    public GetCatalogSyncStatusUseCase(CatalogChunkStorePort store, IndexingLockPort indexingLock,
            EmbeddingPort embedding) {
        this.store = store;
        this.indexingLock = indexingLock;
        this.embedding = embedding;
    }

    @Override
    public Mono<CatalogSyncStatus> getStatus() {
        return store.findLatestSyncRun()
                .flatMap(optional -> {
                    if (optional.isEmpty()) {
                        return Mono.just(CatalogSyncStatus.idle(embedding.modelName()));
                    }
                    CatalogSyncStatus latest = optional.get();
                    if (latest.status() != CatalogSyncState.RUNNING) {
                        return Mono.just(latest);
                    }
                    return indexingLock.isHeld(RetrievalConstants.CATALOG_LOCK_NAME)
                            .flatMap(held -> {
                                if (Boolean.TRUE.equals(held)) {
                                    return Mono.just(latest);
                                }
                                return store.reconcileOrphanRunningRuns(
                                                RetrievalConstants.CATALOG_SYNC_INTERRUPTED_CODE,
                                                "Catalog synchronization lock expired before completion")
                                        .then(store.findLatestSyncRun())
                                        .map(reconciled -> reconciled.orElse(latest));
                            });
                });
    }
}
