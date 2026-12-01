package com.shoplab.retrieval.domain.model;

import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import java.util.UUID;

/** Outcome summary of a completed or failed catalog synchronization run. */
public record CatalogSyncSummary(
        UUID runId,
        CatalogSyncState status,
        String embeddingModel,
        int productsRead,
        int indexedCount,
        int unchangedCount,
        int deletedCount,
        int failedCount,
        long durationMs,
        String errorCode) {
}
