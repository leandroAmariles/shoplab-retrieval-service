package com.shoplab.retrieval.application.port.out;

import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.EmbeddedProductChunk;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import reactor.core.publisher.Mono;

/** Persistence port for product chunks, vector similarity search, and sync run tracking. */
public interface CatalogChunkStorePort {

    Mono<UUID> findCatalogDocumentId();

    Mono<Map<String, String>> findExistingHashes(List<String> productIds, String embeddingModel);

    Mono<Integer> touchSyncRunId(List<String> productIds, UUID runId);

    Mono<Integer> upsertProductChunks(UUID catalogDocumentId, List<EmbeddedProductChunk> chunks,
            String embeddingModel, UUID runId);

    Mono<Integer> deleteStaleProducts(UUID runId);

    Mono<List<ProductSearchResult>> searchProducts(float[] queryVector, String embeddingModel, int limit);

    default Mono<List<ProductSearchResult>> searchProducts(float[] queryVector, String embeddingModel, int limit,
            MetadataFilterCriteria filters) {
        return searchProducts(queryVector, embeddingModel, limit);
    }

    Mono<CatalogSyncStatus> createSyncRun(UUID runId, String embeddingModel, CatalogSyncCommand command);

    Mono<Void> updateSyncProgress(UUID runId, int productsRead, int indexedCount, int unchangedCount,
            int failedCount);

    Mono<Void> completeSyncRun(UUID runId, int productsRead, int indexedCount, int unchangedCount,
            int deletedCount, int failedCount);

    Mono<Void> failSyncRun(UUID runId, int productsRead, int indexedCount, int unchangedCount,
            int failedCount, String errorCode, String errorDetail);

    Mono<Optional<CatalogSyncStatus>> findLatestSyncRun();

    Mono<Integer> reconcileOrphanRunningRuns(String errorCode, String errorDetail);
}
