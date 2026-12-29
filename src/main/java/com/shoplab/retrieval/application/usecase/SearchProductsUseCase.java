package com.shoplab.retrieval.application.usecase;

import com.shoplab.retrieval.application.port.in.SearchProductsServicePort;
import com.shoplab.retrieval.application.port.out.CatalogMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.application.port.out.ProductVectorSearchPort;
import com.shoplab.retrieval.config.CatalogProperties;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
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
    private final ProductVectorSearchPort store;
    private final CatalogMetricsPort metrics;
    private final CatalogProperties properties;
    private final MetadataFilterValidator filterValidator;
    private final HybridSearchExecutor hybrid;
    private final LexicalSearchPort lexical;

    public SearchProductsUseCase(EmbeddingPort embedding, ProductVectorSearchPort store,
            CatalogMetricsPort metrics, CatalogProperties properties) {
        this(embedding, store, metrics, properties, new MetadataFilterValidator());
    }

    public SearchProductsUseCase(EmbeddingPort embedding, ProductVectorSearchPort store,
            CatalogMetricsPort metrics, CatalogProperties properties, MetadataFilterValidator filterValidator) {
        this(embedding, store, metrics, properties, filterValidator, null, null);
    }

    @Autowired
    public SearchProductsUseCase(EmbeddingPort embedding, ProductVectorSearchPort store,
            CatalogMetricsPort metrics, CatalogProperties properties, MetadataFilterValidator filterValidator,
            HybridSearchExecutor hybrid, LexicalSearchPort lexical) {
        this.embedding = embedding;
        this.store = store;
        this.metrics = metrics;
        this.properties = properties;
        this.filterValidator = filterValidator;
        this.hybrid = hybrid;
        this.lexical = lexical;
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

    /**
     * The same eligible products and filters as the vector search, ranked twice (by similarity and by shared terms)
     * and fused (specs/LAB-35). The query and the filters are validated before the model or the database are used.
     */
    @Override
    public Mono<HybridSearchOutcome<ProductSearchResult>> searchHybrid(String query, Integer limit,
            MetadataFilterCriteria filters) {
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
            String text = query.trim();
            HybridSearchExecutor.Branches<ProductSearchResult> branches = new HybridSearchExecutor.Branches<>(
                    (vector, candidates) -> effectiveFilters.hasSecondaryFilters()
                            ? store.searchProducts(vector, model, candidates, effectiveFilters)
                            : store.searchProducts(vector, model, candidates),
                    (vector, candidates) -> lexical.searchProducts(text, model, vector, candidates,
                            effectiveFilters));
            return hybrid.execute(text, effectiveLimit, ChunkSourceType.PRODUCT, ProductSearchResult::productId,
                            branches)
                    .doOnNext(outcome -> metrics.recordSearch(
                            Duration.ofNanos(System.nanoTime() - startedAt), outcome.hits().size()));
        });
    }

    @Override
    public String embeddingModel() {
        return embedding.modelName();
    }
}
