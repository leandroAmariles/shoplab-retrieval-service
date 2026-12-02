package com.shoplab.retrieval.application.port.out;

import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.DegradationReason;
import com.shoplab.retrieval.domain.model.enums.IndexOutcome;
import com.shoplab.retrieval.domain.model.enums.RetrievalBranch;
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

    /**
     * A hybrid search finished: {@code outcome} is {@code fused}, {@code degraded_lexical_only} or
     * {@code degraded_vector_only} (specs/LAB-35).
     */
    default void recordHybridSearch(ChunkSourceType sourceType, String outcome) {
        // optional in test doubles
    }

    /** How long one branch of a hybrid search took, whether it answered or not. */
    default void recordHybridBranch(RetrievalBranch branch, ChunkSourceType sourceType, Duration elapsed) {
        // optional in test doubles
    }

    /**
     * How many of the results of a hybrid search came from {@code vector_only}, {@code lexical_only} or {@code both}
     * branches.
     */
    default void recordHybridContribution(ChunkSourceType sourceType, String contribution, int count) {
        // optional in test doubles
    }

    default void recordHybridDegraded(DegradationReason reason) {
        // optional in test doubles
    }
}
