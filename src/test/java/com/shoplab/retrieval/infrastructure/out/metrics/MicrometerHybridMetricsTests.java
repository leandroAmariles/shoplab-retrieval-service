package com.shoplab.retrieval.infrastructure.out.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.DegradationReason;
import com.shoplab.retrieval.domain.model.enums.RetrievalBranch;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Names, tags and bounded values of the hybrid search metrics (specs/LAB-35, contracts/configuration-observability). */
class MicrometerHybridMetricsTests {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final MicrometerEmbeddingMetrics metrics = new MicrometerEmbeddingMetrics(registry);

    @Test
    void aSearchIsCountedBySourceTypeAndHowItEnded() {
        metrics.recordHybridSearch(ChunkSourceType.KNOWLEDGE, "fused");
        metrics.recordHybridSearch(ChunkSourceType.KNOWLEDGE, "fused");
        metrics.recordHybridSearch(ChunkSourceType.PRODUCT, "degraded_lexical_only");
        metrics.recordHybridSearch(ChunkSourceType.PRODUCT, "degraded_vector_only");

        assertThat(count("retrieval.search.hybrid", "source_type", "knowledge", "outcome", "fused")).isEqualTo(2);
        assertThat(count("retrieval.search.hybrid", "source_type", "product", "outcome", "degraded_lexical_only"))
                .isEqualTo(1);
        assertThat(count("retrieval.search.hybrid", "source_type", "product", "outcome", "degraded_vector_only"))
                .isEqualTo(1);
    }

    @Test
    void eachBranchHasItsOwnTimerPerSourceType() {
        metrics.recordHybridBranch(RetrievalBranch.VECTOR, ChunkSourceType.KNOWLEDGE, Duration.ofMillis(12));
        metrics.recordHybridBranch(RetrievalBranch.LEXICAL, ChunkSourceType.KNOWLEDGE, Duration.ofMillis(3));
        metrics.recordHybridBranch(RetrievalBranch.LEXICAL, ChunkSourceType.KNOWLEDGE, Duration.ofMillis(5));

        assertThat(registry.get("retrieval.search.hybrid.branch.duration").tag("branch", "vector")
                .tag("source_type", "knowledge").timer().count()).isEqualTo(1);
        assertThat(registry.get("retrieval.search.hybrid.branch.duration").tag("branch", "lexical")
                .tag("source_type", "knowledge").timer().count()).isEqualTo(2);
    }

    @Test
    void theContributionCountsEveryResultByTheBranchesThatFoundIt() {
        metrics.recordHybridContribution(ChunkSourceType.KNOWLEDGE, "both", 2);
        metrics.recordHybridContribution(ChunkSourceType.KNOWLEDGE, "both", 1);
        metrics.recordHybridContribution(ChunkSourceType.KNOWLEDGE, "lexical_only", 1);
        metrics.recordHybridContribution(ChunkSourceType.KNOWLEDGE, "vector_only", 4);

        assertThat(count("retrieval.search.hybrid.contribution", "source_type", "knowledge", "contribution", "both"))
                .isEqualTo(3);
        assertThat(count("retrieval.search.hybrid.contribution", "source_type", "knowledge", "contribution",
                "lexical_only")).isEqualTo(1);
        assertThat(count("retrieval.search.hybrid.contribution", "source_type", "knowledge", "contribution",
                "vector_only")).isEqualTo(4);
    }

    @Test
    void aDegradationIsCountedByReasonWithTheFiveBoundedValues() {
        for (DegradationReason reason : DegradationReason.values()) {
            metrics.recordHybridDegraded(reason);
        }
        metrics.recordHybridDegraded(DegradationReason.EMBEDDING_TIMEOUT);

        assertThat(count("retrieval.search.hybrid.degraded", "reason", "embedding_timeout")).isEqualTo(2);
        assertThat(count("retrieval.search.hybrid.degraded", "reason", "lexical_failure")).isEqualTo(1);
        assertThat(registry.find("retrieval.search.hybrid.degraded").counters()).hasSize(5);
    }

    @Test
    void noTagCarriesAnythingOtherThanTheBoundedKeys() {
        metrics.recordHybridSearch(ChunkSourceType.KNOWLEDGE, "fused");
        metrics.recordHybridBranch(RetrievalBranch.VECTOR, ChunkSourceType.PRODUCT, Duration.ofMillis(1));
        metrics.recordHybridContribution(ChunkSourceType.PRODUCT, "both", 1);
        metrics.recordHybridDegraded(DegradationReason.LEXICAL_TIMEOUT);

        Set<String> tagKeys = registry.getMeters().stream().map(Meter::getId).flatMap(id -> id.getTags().stream())
                .map(Tag::getKey).collect(Collectors.toSet());

        assertThat(tagKeys).containsExactlyInAnyOrder("source_type", "outcome", "branch", "contribution", "reason");
    }

    private double count(String name, String... tags) {
        return registry.get(name).tags(tags).counter().count();
    }
}
