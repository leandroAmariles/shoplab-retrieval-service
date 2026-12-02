package com.shoplab.retrieval.infrastructure.in.rest.util.mapper;

import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.infrastructure.in.rest.dto.CatalogSyncStatusResponse;
import com.shoplab.retrieval.infrastructure.in.rest.dto.ProductSearchHitResponse;
import com.shoplab.retrieval.infrastructure.in.rest.dto.ProductSearchResponse;
import java.util.List;

/** Static mapper between catalog domain models and REST DTOs. */
public final class CatalogResponseMapper {

    private CatalogResponseMapper() {
    }

    public static ProductSearchResponse toSearchResponse(String model, List<ProductSearchResult> results) {
        List<ProductSearchHitResponse> hits = results.stream()
                .map(hit -> new ProductSearchHitResponse(
                        hit.productId(),
                        hit.content(),
                        hit.score(),
                        hit.category(),
                        hit.categoryEn(),
                        hit.referencePrice(),
                        hit.stock(),
                        hit.inStock()))
                .toList();
        return new ProductSearchResponse(model, hits);
    }

    /** The hybrid answer: the same hits plus how they were found and whether a branch was unavailable. */
    public static ProductSearchResponse toHybridSearchResponse(String model,
            HybridSearchOutcome<ProductSearchResult> outcome) {
        List<ProductSearchHitResponse> hits = outcome.hits().stream()
                .map(fused -> new ProductSearchHitResponse(
                        fused.hit().productId(),
                        fused.hit().content(),
                        fused.hit().score(),
                        fused.hit().category(),
                        fused.hit().categoryEn(),
                        fused.hit().referencePrice(),
                        fused.hit().stock(),
                        fused.hit().inStock(),
                        fused.fusedScore(),
                        fused.branches().stream().map(Enum::name).toList()))
                .toList();
        return new ProductSearchResponse(model, hits, outcome.mode().name(), outcome.degraded(),
                outcome.reason() == null ? null : outcome.reason().name(), outcome.vectorCandidates(),
                outcome.lexicalCandidates());
    }

    public static CatalogSyncStatusResponse toStatusResponse(CatalogSyncStatus status) {
        return new CatalogSyncStatusResponse(
                status.runId(),
                status.status().name(),
                status.embeddingModel(),
                status.forceReindex(),
                status.maxProducts(),
                status.productsRead(),
                status.indexedCount(),
                status.unchangedCount(),
                status.deletedCount(),
                status.failedCount(),
                status.errorCode(),
                status.errorDetail(),
                status.startedAt(),
                status.finishedAt());
    }
}
