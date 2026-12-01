package com.shoplab.retrieval.infrastructure.in.rest.util.mapper;

import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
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
