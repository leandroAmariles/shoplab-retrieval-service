package com.shoplab.retrieval.infrastructure.in.rest;

import com.shoplab.retrieval.application.port.in.GetCatalogSyncStatusServicePort;
import com.shoplab.retrieval.application.port.in.SearchProductsServicePort;
import com.shoplab.retrieval.application.port.in.SyncCatalogServicePort;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.infrastructure.in.rest.dto.CatalogSyncStatusResponse;
import com.shoplab.retrieval.infrastructure.in.rest.dto.ProductSearchResponse;
import com.shoplab.retrieval.infrastructure.in.rest.util.mapper.CatalogResponseMapper;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * REST endpoints for catalog product semantic search and catalog indexing synchronization (specs/LAB-34).
 */
@RestController
@RequestMapping("/api/knowledge")
public class CatalogSearchController {

    private final SearchProductsServicePort searchProducts;
    private final SyncCatalogServicePort syncCatalog;
    private final GetCatalogSyncStatusServicePort syncStatus;

    public CatalogSearchController(SearchProductsServicePort searchProducts,
            SyncCatalogServicePort syncCatalog, GetCatalogSyncStatusServicePort syncStatus) {
        this.searchProducts = searchProducts;
        this.syncCatalog = syncCatalog;
        this.syncStatus = syncStatus;
    }

    @GetMapping("/products/search")
    public Mono<ProductSearchResponse> searchProducts(
            @RequestParam(name = "query", required = false) String query,
            @RequestParam(name = "limit", required = false) Integer limit) {
        return searchProducts.search(query, limit)
                .map(results -> CatalogResponseMapper.toSearchResponse(searchProducts.embeddingModel(), results));
    }

    @PostMapping("/catalog/sync")
    public Mono<ResponseEntity<CatalogSyncStatusResponse>> triggerSync(
            @RequestParam(name = "force", required = false, defaultValue = "false") boolean force,
            @RequestParam(name = "maxProducts", required = false) Integer maxProducts) {
        return syncCatalog.triggerSync(new CatalogSyncCommand(force, maxProducts))
                .map(status -> ResponseEntity.status(HttpStatus.ACCEPTED)
                        .body(CatalogResponseMapper.toStatusResponse(status)));
    }

    @GetMapping("/catalog/sync/status")
    public Mono<CatalogSyncStatusResponse> getSyncStatus() {
        return syncStatus.getStatus().map(CatalogResponseMapper::toStatusResponse);
    }
}
