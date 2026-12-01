package com.shoplab.retrieval.domain.model;

import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import java.time.Instant;
import java.util.UUID;

/** Observable state of the latest catalog synchronization run. */
public record CatalogSyncStatus(
        UUID runId,
        CatalogSyncState status,
        String embeddingModel,
        boolean forceReindex,
        Integer maxProducts,
        int productsRead,
        int indexedCount,
        int unchangedCount,
        int deletedCount,
        int failedCount,
        String errorCode,
        String errorDetail,
        Instant startedAt,
        Instant finishedAt) {

    public static CatalogSyncStatus idle(String embeddingModel) {
        return new CatalogSyncStatus(null, CatalogSyncState.IDLE, embeddingModel, false, null,
                0, 0, 0, 0, 0, null, null, null, null);
    }
}
