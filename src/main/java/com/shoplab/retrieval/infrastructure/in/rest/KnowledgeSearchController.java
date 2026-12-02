package com.shoplab.retrieval.infrastructure.in.rest;

import com.shoplab.retrieval.application.port.in.SearchChunksServicePort;
import com.shoplab.retrieval.application.usecase.MetadataFilterValidator;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.SearchMode;
import com.shoplab.retrieval.infrastructure.in.rest.dto.KnowledgeSearchResponse;
import com.shoplab.retrieval.infrastructure.in.rest.util.mapper.KnowledgeSearchResponseMapper;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * Read-only access to the same search the chat uses (specs/LAB-28-retrieval-metrics, specs/LAB-36, ADR-0024). It lets
 * the evaluation in {@code eval/} measure the real search without reaching the tables of this module (ADR-0015). It
 * returns the order of the search as is: the similarity threshold and the context budget belong to the chat
 * (ADR-0018). Errors are typed and mapped only by the {@code GlobalExceptionHandler}; the query and metadata filters
 * are validated before embedding.
 */
@RestController
@RequestMapping("/api/knowledge/search")
public class KnowledgeSearchController {

    private final SearchChunksServicePort search;
    private final MetadataFilterValidator filterValidator;

    public KnowledgeSearchController(SearchChunksServicePort search) {
        this(search, new MetadataFilterValidator());
    }

    public KnowledgeSearchController(SearchChunksServicePort search, MetadataFilterValidator filterValidator) {
        this.search = search;
        this.filterValidator = filterValidator;
    }

    @Autowired
    public KnowledgeSearchController(SearchChunksServicePort search,
            ObjectProvider<MetadataFilterValidator> filterValidatorProvider) {
        this(search, filterValidatorProvider.getIfAvailable(MetadataFilterValidator::new));
    }

    @GetMapping
    public Mono<KnowledgeSearchResponse> search(
            @RequestParam(name = "query", required = false) String query,
            @RequestParam(name = "limit", required = false) Integer limit,
            @RequestParam(name = "sourceType", required = false) String sourceType,
            @RequestParam(name = "topics", required = false) List<String> topics,
            @RequestParam(name = "documentType", required = false) String documentType,
            @RequestParam(name = "category", required = false) String category,
            @RequestParam(name = "minPrice", required = false) String minPrice,
            @RequestParam(name = "maxPrice", required = false) String maxPrice,
            @RequestParam(name = "inStock", required = false) String inStock,
            @RequestParam(name = "searchMode", required = false) String searchMode) {
        boolean hasFilterParams = sourceType != null || (topics != null && !topics.isEmpty()) || documentType != null
                || category != null || minPrice != null || maxPrice != null || inStock != null;
        if (!hasFilterParams && searchMode == null) {
            return search.search(query, limit)
                    .map(results -> KnowledgeSearchResponseMapper.toResponse(search.embeddingModel(), results));
        }
        return Mono.defer(() -> {
            SearchMode mode = filterValidator.parseSearchMode(searchMode);
            MetadataFilterCriteria criteria = hasFilterParams
                    ? filterValidator.parseAndValidate(sourceType, topics, documentType, category, minPrice,
                            maxPrice, inStock, ChunkSourceType.KNOWLEDGE, false)
                    : MetadataFilterCriteria.defaultKnowledge();
            if (mode == SearchMode.HYBRID) {
                return search.searchHybrid(query, limit, criteria).map(outcome ->
                        KnowledgeSearchResponseMapper.toHybridResponse(search.embeddingModel(), outcome));
            }
            Mono<List<SearchResult>> results = hasFilterParams
                    ? search.search(query, limit, criteria) : search.search(query, limit);
            return results.map(found -> KnowledgeSearchResponseMapper.toResponse(search.embeddingModel(), found));
        });
    }
}
