package com.shoplab.retrieval.application.usecase;

import com.shoplab.retrieval.application.port.in.SearchProductsServicePort;
import com.shoplab.retrieval.application.port.out.CatalogChunkStorePort;
import com.shoplab.retrieval.application.port.out.CatalogMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.config.CatalogProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import java.time.Duration;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/** Natural-language semantic search over indexed catalog products. */
@Service
public class SearchProductsUseCase implements SearchProductsServicePort {

    private final EmbeddingPort embedding;
    private final CatalogChunkStorePort store;
    private final CatalogMetricsPort metrics;
    private final CatalogProperties properties;
    private final MetadataFilterValidator filterValidator;

    public SearchProductsUseCase(EmbeddingPort embedding, CatalogChunkStorePort store,
            CatalogMetricsPort metrics, CatalogProperties properties) {
        this(embedding, store, metrics, properties, new MetadataFilterValidator());
    }

    @Autowired
    public SearchProductsUseCase(EmbeddingPort embedding, CatalogChunkStorePort store,
            CatalogMetricsPort metrics, CatalogProperties properties, MetadataFilterValidator filterValidator) {
        this.embedding = embedding;
        this.store = store;
        this.metrics = metrics;
        this.properties = properties;
        this.filterValidator = filterValidator;
    }

    @Override
    public Mono<List<ProductSearchResult>> search(String query, Integer limit) {
        return search(query, limit, MetadataFilterCriteria.defaultProduct());
    }

    @Override
    public Mono<List<ProductSearchResult>> search(String query, Integer limit, MetadataFilterCriteria filters) {
        return Mono.defer(() -> {
            if (query == null || query.isBlank()) {
                return Mono.error(ExceptionUtil.business(ResponseCodeEnum.SEARCH_QUERY_INVALID));
            }
            if (limit != null && (limit < 1 || limit > RetrievalConstants.MAX_SEARCH_LIMIT)) {
                return Mono.error(ExceptionUtil.business(ResponseCodeEnum.SEARCH_QUERY_INVALID));
            }
            MetadataFilterCriteria effectiveFilters = filters == null
                    ? MetadataFilterCriteria.defaultProduct() : filters;
            filterValidator.validateCriteria(effectiveFilters);
            int effectiveLimit = limit == null ? properties.searchDefaultLimit() : limit;
            long startedAt = System.nanoTime();
            String model = embedding.modelName();
            return embedding.embed(List.of(query.trim()), EmbeddingPurpose.SEARCH_QUERY)
                    .flatMap(vectors -> effectiveFilters.hasSecondaryFilters()
                            ? store.searchProducts(vectors.get(0), model, effectiveLimit, effectiveFilters)
                            : store.searchProducts(vectors.get(0), model, effectiveLimit))
                    .doOnNext(results -> metrics.recordSearch(
                            Duration.ofNanos(System.nanoTime() - startedAt), results.size()));
        });
    }

    @Override
    public String embeddingModel() {
        return embedding.modelName();
    }
}
