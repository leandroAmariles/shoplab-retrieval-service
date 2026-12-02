package com.shoplab.retrieval.infrastructure.in.rest;

import com.shoplab.retrieval.application.port.in.GetCatalogSyncStatusServicePort;
import com.shoplab.retrieval.application.port.in.SearchProductsServicePort;
import com.shoplab.retrieval.application.port.in.SyncCatalogServicePort;
import com.shoplab.retrieval.application.usecase.MetadataFilterValidator;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.SearchMode;
import com.shoplab.retrieval.infrastructure.in.rest.dto.CatalogSyncStatusResponse;
import com.shoplab.retrieval.infrastructure.in.rest.dto.ProductSearchResponse;
import com.shoplab.retrieval.infrastructure.in.rest.util.mapper.CatalogResponseMapper;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * REST endpoints for catalog product semantic search and catalog indexing synchronization (specs/LAB-34, specs/LAB-36).
 */
@RestController
@RequestMapping("/api/knowledge")
public class CatalogSearchController {

    private final SearchProductsServicePort searchProducts;
    private final SyncCatalogServicePort syncCatalog;
    private final GetCatalogSyncStatusServicePort syncStatus;
    private final MetadataFilterValidator filterValidator;

    public CatalogSearchController(SearchProductsServicePort searchProducts,
            SyncCatalogServicePort syncCatalog, GetCatalogSyncStatusServicePort syncStatus) {
        this(searchProducts, syncCatalog, syncStatus, new MetadataFilterValidator());
    }

    public CatalogSearchController(SearchProductsServicePort searchProducts,
            SyncCatalogServicePort syncCatalog, GetCatalogSyncStatusServicePort syncStatus,
            MetadataFilterValidator filterValidator) {
        this.searchProducts = searchProducts;
        this.syncCatalog = syncCatalog;
        this.syncStatus = syncStatus;
        this.filterValidator = filterValidator;
    }

    @Autowired
    public CatalogSearchController(SearchProductsServicePort searchProducts,
            SyncCatalogServicePort syncCatalog, GetCatalogSyncStatusServicePort syncStatus,
            ObjectProvider<MetadataFilterValidator> filterValidatorProvider) {
        this(searchProducts, syncCatalog, syncStatus,
                filterValidatorProvider.getIfAvailable(MetadataFilterValidator::new));
    }

    @GetMapping("/products/search")
    public Mono<ProductSearchResponse> searchProducts(
            @RequestParam(name = "query", required = false) String query,
            @RequestParam(name = "limit", required = false) Integer limit,
            @RequestParam(name = "category", required = false) String category,
            @RequestParam(name = "minPrice", required = false) String minPrice,
            @RequestParam(name = "maxPrice", required = false) String maxPrice,
            @RequestParam(name = "inStock", required = false) String inStock,
            @RequestParam(name = "searchMode", required = false) String searchMode) {
        boolean hasFilterParams = category != null || minPrice != null || maxPrice != null || inStock != null;
        if (!hasFilterParams && searchMode == null) {
            return searchProducts.search(query, limit)
                    .map(results -> CatalogResponseMapper.toSearchResponse(searchProducts.embeddingModel(), results));
        }
        return Mono.defer(() -> {
            SearchMode mode = filterValidator.parseSearchMode(searchMode);
            MetadataFilterCriteria criteria = hasFilterParams
                    ? filterValidator.parseAndValidate(ChunkSourceType.PRODUCT.name(), null, null, category,
                            minPrice, maxPrice, inStock, ChunkSourceType.PRODUCT, true)
                    : MetadataFilterCriteria.defaultProduct();
            if (mode == SearchMode.HYBRID) {
                return searchProducts.searchHybrid(query, limit, criteria).map(outcome ->
                        CatalogResponseMapper.toHybridSearchResponse(searchProducts.embeddingModel(), outcome));
            }
            Mono<List<ProductSearchResult>> results = hasFilterParams
                    ? searchProducts.search(query, limit, criteria) : searchProducts.search(query, limit);
            return results.map(found ->
                    CatalogResponseMapper.toSearchResponse(searchProducts.embeddingModel(), found));
        });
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
