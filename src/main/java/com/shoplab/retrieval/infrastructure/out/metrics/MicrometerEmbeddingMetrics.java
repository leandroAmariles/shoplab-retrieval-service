package com.shoplab.retrieval.infrastructure.out.metrics;

import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.DegradationReason;
import com.shoplab.retrieval.domain.model.enums.IndexOutcome;
import com.shoplab.retrieval.domain.model.enums.RetrievalBranch;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Locale;
import org.springframework.stereotype.Component;

/** Embeddings and search metrics on the Prometheus registry; the only tag has a fixed set of values. */
@Component
public class MicrometerEmbeddingMetrics implements EmbeddingMetricsPort {

    private final MeterRegistry registry;

    public MicrometerEmbeddingMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void recordBatch(IndexOutcome outcome, Duration elapsed) {
        Timer.builder(RetrievalConstants.EMBEDDING_BATCH_METRIC)
                .description("Duration of a batch sent to the embedding model by outcome")
                .tag(RetrievalConstants.OUTCOME_TAG, outcome.tagValue())
                .publishPercentileHistogram()
                .register(registry)
                .record(elapsed);
    }

    @Override
    public void recordDocument(IndexOutcome outcome) {
        Counter.builder(RetrievalConstants.EMBEDDING_DOCUMENTS_METRIC)
                .description("Documents processed by the embeddings step by outcome")
                .tag(RetrievalConstants.OUTCOME_TAG, outcome.tagValue())
                .register(registry)
                .increment();
    }

    @Override
    public void recordSearch(Duration elapsed) {
        Timer.builder(RetrievalConstants.SEARCH_METRIC)
                .description("Duration of a vector search, including the embedding of the query")
                .publishPercentileHistogram()
                .register(registry)
                .record(elapsed);
    }

    @Override
    public void recordFilteredSearch(ChunkSourceType sourceType, boolean hasSecondaryFilters) {
        Counter.builder(RetrievalConstants.FILTERED_SEARCH_METRIC)
                .description("Vector store searches executed by source type and secondary filter presence")
                .tag(RetrievalConstants.SOURCE_TYPE_TAG, sourceType.name().toLowerCase(Locale.ROOT))
                .tag(RetrievalConstants.HAS_SECONDARY_FILTERS_TAG, String.valueOf(hasSecondaryFilters))
                .register(registry)
                .increment();
    }

    @Override
    public void recordHybridSearch(ChunkSourceType sourceType, String outcome) {
        Counter.builder(RetrievalConstants.HYBRID_SEARCH_METRIC)
                .description("Hybrid searches by source type and how they ended")
                .tag(RetrievalConstants.SOURCE_TYPE_TAG, sourceTag(sourceType))
                .tag(RetrievalConstants.HYBRID_OUTCOME_TAG, outcome)
                .register(registry)
                .increment();
    }

    @Override
    public void recordHybridBranch(RetrievalBranch branch, ChunkSourceType sourceType, Duration elapsed) {
        Timer.builder(RetrievalConstants.HYBRID_BRANCH_DURATION_METRIC)
                .description("Duration of one branch of a hybrid search, whether it answered or not")
                .tag(RetrievalConstants.BRANCH_TAG, branch.name().toLowerCase(Locale.ROOT))
                .tag(RetrievalConstants.SOURCE_TYPE_TAG, sourceTag(sourceType))
                .publishPercentileHistogram()
                .register(registry)
                .record(elapsed);
    }

    @Override
    public void recordHybridContribution(ChunkSourceType sourceType, String contribution, int count) {
        Counter.builder(RetrievalConstants.HYBRID_CONTRIBUTION_METRIC)
                .description("Results of hybrid searches by the branches that found them")
                .tag(RetrievalConstants.SOURCE_TYPE_TAG, sourceTag(sourceType))
                .tag(RetrievalConstants.CONTRIBUTION_TAG, contribution)
                .register(registry)
                .increment(count);
    }

    @Override
    public void recordHybridDegraded(DegradationReason reason) {
        Counter.builder(RetrievalConstants.HYBRID_DEGRADED_METRIC)
                .description("Hybrid searches that answered with a single branch by reason")
                .tag(RetrievalConstants.REASON_TAG, reason.tagValue())
                .register(registry)
                .increment();
    }

    private static String sourceTag(ChunkSourceType sourceType) {
        return sourceType.name().toLowerCase(Locale.ROOT);
    }

    @Override
    public void recordFilterValidationError(String reason) {
        Counter.builder(RetrievalConstants.FILTER_VALIDATION_ERRORS_METRIC)
                .description("Metadata filter validation rejections by bounded reason")
                .tag(RetrievalConstants.REASON_TAG, reason)
                .register(registry)
                .increment();
    }
}
