package com.shoplab.retrieval.application.port.out;

import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import java.util.List;
import reactor.core.publisher.Mono;

/**
 * The full-text branch of the hybrid search (specs/LAB-35): chunks whose text shares terms with the query, best match
 * first, under the same eligibility and metadata filters as the vector branch. The text of the query is only ever
 * data: it is never interpreted as search operators.
 */
public interface LexicalSearchPort {

    /**
     * Knowledge chunks (or product chunks, when the filters say so) that share terms with {@code query}.
     * {@code score} is the cosine similarity with {@code queryVector}; without a vector (the embedding model was
     * unavailable) it is {@code 0.0}, which the caller reports as a degraded answer. Empty when the query has no
     * usable term.
     */
    Mono<List<SearchResult>> searchKnowledge(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria filters);

    /** The same for catalog products. */
    Mono<List<ProductSearchResult>> searchProducts(String query, String model, float[] queryVector, int candidates,
            MetadataFilterCriteria filters);
}
