package com.shoplab.retrieval.application.port.out;

import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.ProductSearchResult;
import java.util.List;
import reactor.core.publisher.Mono;

/**
 * The vector similarity search over the product chunks of the catalog. It is apart from
 * {@link CatalogChunkStorePort} so that the writes of LAB-138 (R2DBC) and the search of LAB-139 can be migrated one at
 * a time.
 */
public interface ProductVectorSearchPort {

    Mono<List<ProductSearchResult>> searchProducts(float[] queryVector, String embeddingModel, int limit);

    default Mono<List<ProductSearchResult>> searchProducts(float[] queryVector, String embeddingModel, int limit,
            MetadataFilterCriteria filters) {
        return searchProducts(queryVector, embeddingModel, limit);
    }
}
