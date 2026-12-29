package com.shoplab.retrieval.application.port.out;

import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.SearchResult;
import java.util.List;
import reactor.core.publisher.Mono;

/**
 * The vector similarity search over the chunks of the knowledge base. It is apart from {@link EmbeddingStorePort} so
 * that the writes of LAB-138 (R2DBC) and the search of LAB-139 can be migrated one at a time.
 */
public interface KnowledgeVectorSearchPort {

    /** The closest chunks that have a vector from {@code model}, closest first. */
    Mono<List<SearchResult>> search(float[] query, String model, int limit);

    /** The closest chunks matching {@code filters} that have a vector from {@code model}, closest first. */
    default Mono<List<SearchResult>> search(float[] query, String model, int limit, MetadataFilterCriteria filters) {
        return search(query, model, limit);
    }

    /** Whether some chunk has a vector from a model other than {@code model} (a model change not reindexed yet). */
    Mono<Boolean> hasChunksFromOtherModels(String model);
}
