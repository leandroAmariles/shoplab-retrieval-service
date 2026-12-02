package com.shoplab.retrieval.application.port.out;

import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.IndexOutcome;
import java.time.Duration;

public interface EmbeddingMetricsPort {

    void recordBatch(IndexOutcome outcome, Duration elapsed);

    void recordDocument(IndexOutcome outcome);

    void recordSearch(Duration elapsed);

    default void recordFilteredSearch(ChunkSourceType sourceType, boolean hasSecondaryFilters) {
        // optional in test doubles
    }

    default void recordFilterValidationError(String reason) {
        // optional in test doubles
    }
}
