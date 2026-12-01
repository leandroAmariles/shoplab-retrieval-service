package com.shoplab.retrieval.infrastructure.in.rest.dto;

import java.time.Instant;
import java.util.UUID;

public record CatalogSyncStatusResponse(
        UUID runId,
        String status,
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
}
