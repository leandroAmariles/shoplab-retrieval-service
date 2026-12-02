package com.shoplab.retrieval.application.port.in;

import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.SearchResult;
import java.util.List;
import reactor.core.publisher.Mono;

public interface SearchChunksServicePort {

    /**
     * Finds the chunks closest to the query among those that have a vector from the configured model. A blank query
     * is rejected without calling the model; with nothing to compare the result is an empty list. A null
     * {@code limit} uses the configured one.
     */
    Mono<List<SearchResult>> search(String query, Integer limit);

    /**
     * Finds the chunks closest to the query matching {@code filters} among those that have a vector from the
     * configured model.
     */
    default Mono<List<SearchResult>> search(String query, Integer limit, MetadataFilterCriteria filters) {
        return search(query, limit);
    }

    /**
     * The hybrid search (specs/LAB-35): the vector ranking and the full-text ranking of the same eligible chunks, fused
     * with Reciprocal Rank Fusion. The outcome says whether one of the two rankings was unavailable.
     */
    default Mono<HybridSearchOutcome<SearchResult>> searchHybrid(String query, Integer limit,
            MetadataFilterCriteria filters) {
        return Mono.error(new UnsupportedOperationException("This search does not support the hybrid mode"));
    }

    /**
     * The embedding model the search compares with: only chunks with a vector from this model can be found
     * (ADR-0017). It lets a caller record which model a result belongs to.
     */
    String embeddingModel();
}
