package com.shoplab.retrieval.application.usecase;

import com.shoplab.retrieval.application.port.in.SearchChunksServicePort;
import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.config.EmbeddingProperties;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/** Vector search: the query is embedded with the configured model and compared only with that model's vectors. */
@Service
public class SearchChunksUseCase implements SearchChunksServicePort {

    private static final Logger LOG = LoggerFactory.getLogger(SearchChunksUseCase.class);

    private final EmbeddingPort embedding;
    private final KnowledgeVectorSearchPort store;
    private final EmbeddingMetricsPort metrics;
    private final EmbeddingProperties properties;
    private final MetadataFilterValidator filterValidator;
    private final HybridSearchExecutor hybrid;
    private final LexicalSearchPort lexical;

    public SearchChunksUseCase(EmbeddingPort embedding, KnowledgeVectorSearchPort store, EmbeddingMetricsPort metrics,
            EmbeddingProperties properties) {
        this(embedding, store, metrics, properties, new MetadataFilterValidator());
    }

    public SearchChunksUseCase(EmbeddingPort embedding, KnowledgeVectorSearchPort store, EmbeddingMetricsPort metrics,
            EmbeddingProperties properties, MetadataFilterValidator filterValidator) {
        this(embedding, store, metrics, properties, filterValidator, null, null);
    }

    @Autowired
    public SearchChunksUseCase(EmbeddingPort embedding, KnowledgeVectorSearchPort store, EmbeddingMetricsPort metrics,
            EmbeddingProperties properties, MetadataFilterValidator filterValidator, HybridSearchExecutor hybrid,
            LexicalSearchPort lexical) {
        this.embedding = embedding;
        this.store = store;
        this.metrics = metrics;
        this.properties = properties;
        this.filterValidator = filterValidator;
        this.hybrid = hybrid;
        this.lexical = lexical;
    }

    @Override
    public Mono<List<SearchResult>> search(String query, Integer limit) {
        return search(query, limit, MetadataFilterCriteria.defaultKnowledge());
    }

    @Override
    public Mono<List<SearchResult>> search(String query, Integer limit, MetadataFilterCriteria filters) {
        return Mono.defer(() -> {
            if (query == null || query.isBlank()) {
                throw ExceptionUtil.business(ResponseCodeEnum.SEARCH_QUERY_INVALID);
            }
            MetadataFilterCriteria effectiveFilters = filters == null
                    ? MetadataFilterCriteria.defaultKnowledge() : filters;
            filterValidator.validateCriteria(effectiveFilters);
            int effectiveLimit = limit == null ? properties.searchLimit()
                    : Math.max(1, Math.min(limit, RetrievalConstants.MAX_SEARCH_LIMIT));
            long startedAt = System.nanoTime();
            String model = embedding.modelName();
            metrics.recordFilteredSearch(effectiveFilters.sourceType(), effectiveFilters.hasSecondaryFilters());
            return embedding.embed(List.of(query), EmbeddingPurpose.SEARCH_QUERY)
                    .flatMap(vectors -> !effectiveFilters.hasSecondaryFilters()
                            && effectiveFilters.sourceType() == ChunkSourceType.KNOWLEDGE
                            ? store.search(vectors.get(0), model, effectiveLimit)
                            : store.search(vectors.get(0), model, effectiveLimit, effectiveFilters))
                    .flatMap(results -> results.isEmpty() && effectiveFilters.sourceType() == ChunkSourceType.KNOWLEDGE
                            ? warnIfModelChanged(model).thenReturn(results)
                            : Mono.just(results))
                    .doFinally(signal -> metrics.recordSearch(Duration.ofNanos(System.nanoTime() - startedAt)));
        });
    }

    /**
     * The same eligible chunks and filters as the vector search, ranked twice (by similarity and by shared terms) and
     * fused (specs/LAB-35). The query and the filters are validated before the model or the database are used.
     */
    @Override
    public Mono<HybridSearchOutcome<SearchResult>> searchHybrid(String query, Integer limit,
            MetadataFilterCriteria filters) {
        return Mono.defer(() -> {
            if (query == null || query.isBlank()) {
                throw ExceptionUtil.business(ResponseCodeEnum.SEARCH_QUERY_INVALID);
            }
            MetadataFilterCriteria effectiveFilters = filters == null
                    ? MetadataFilterCriteria.defaultKnowledge() : filters;
            filterValidator.validateCriteria(effectiveFilters);
            int effectiveLimit = limit == null ? properties.searchLimit()
                    : Math.max(1, Math.min(limit, RetrievalConstants.MAX_SEARCH_LIMIT));
            long startedAt = System.nanoTime();
            String model = embedding.modelName();
            metrics.recordFilteredSearch(effectiveFilters.sourceType(), effectiveFilters.hasSecondaryFilters());
            HybridSearchExecutor.Branches<SearchResult> branches = new HybridSearchExecutor.Branches<>(
                    (vector, candidates) -> vectorBranch(vector, model, candidates, effectiveFilters),
                    (vector, candidates) -> lexical.searchKnowledge(query, model, vector, candidates,
                            effectiveFilters));
            return hybrid.execute(query, effectiveLimit, effectiveFilters.sourceType(), SearchResult::chunkId,
                            branches)
                    .flatMap(outcome -> outcome.hits().isEmpty()
                            && effectiveFilters.sourceType() == ChunkSourceType.KNOWLEDGE
                            ? warnIfModelChanged(model).thenReturn(outcome)
                            : Mono.just(outcome))
                    .doFinally(signal -> metrics.recordSearch(Duration.ofNanos(System.nanoTime() - startedAt)));
        });
    }

    private Mono<List<SearchResult>> vectorBranch(float[] vector, String model, int candidates,
            MetadataFilterCriteria filters) {
        return !filters.hasSecondaryFilters() && filters.sourceType() == ChunkSourceType.KNOWLEDGE
                ? store.search(vector, model, candidates)
                : store.search(vector, model, candidates, filters);
    }

    @Override
    public String embeddingModel() {
        return embedding.modelName();
    }

    /** An empty answer after a model change that was not reindexed is explained in the log, not hidden. */
    private Mono<Void> warnIfModelChanged(String model) {
        return store.hasChunksFromOtherModels(model)
                .doOnNext(changed -> {
                    if (changed) {
                        LOG.warn("No chunk has a vector from model {}: there are vectors from other models, "
                                + "reindex to use the configured one", model);
                    }
                })
                .onErrorResume(error -> Mono.empty())
                .then();
    }
}
