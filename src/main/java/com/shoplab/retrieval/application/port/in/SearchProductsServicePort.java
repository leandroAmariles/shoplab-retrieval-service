package com.shoplab.retrieval.application.port.in;

import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import java.util.List;
import reactor.core.publisher.Mono;

/** Semantic search over indexed catalog products using natural language queries. */
public interface SearchProductsServicePort {

    Mono<List<ProductSearchResult>> search(String query, Integer limit);

    default Mono<List<ProductSearchResult>> search(String query, Integer limit, MetadataFilterCriteria filters) {
        return search(query, limit);
    }

    /** The hybrid search of products (specs/LAB-35): vector and full-text rankings fused with Reciprocal Rank Fusion. */
    default Mono<HybridSearchOutcome<ProductSearchResult>> searchHybrid(String query, Integer limit,
            MetadataFilterCriteria filters) {
        return Mono.error(new UnsupportedOperationException("This search does not support the hybrid mode"));
    }

    String embeddingModel();
}
