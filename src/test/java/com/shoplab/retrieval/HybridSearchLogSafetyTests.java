package com.shoplab.retrieval;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.application.usecase.HybridSearchExecutor;
import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.infrastructure.out.metrics.MicrometerEmbeddingMetrics;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import reactor.core.publisher.Mono;

/** SC-007: a degraded hybrid search leaves in the logs and in the metrics neither the query nor its terms. */
@ExtendWith(OutputCaptureExtension.class)
class HybridSearchLogSafetyTests {

    private static final String SENTINEL = "zxqv-centinela-4711 boleto";

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final DeterministicEmbeddingPort embedding = new DeterministicEmbeddingPort("bge-m3");
    private final HybridSearchExecutor executor = new HybridSearchExecutor(embedding,
            new MicrometerEmbeddingMetrics(registry),
            new RankFusionSettings(60, 4, 20, 200, Duration.ofMillis(500), 512, List.of()));

    private void degradedSearch() {
        embedding.failAlways(ResponseCodeEnum.EMBEDDING_SERVICE_UNAVAILABLE);
        executor.execute(SENTINEL, 3, ChunkSourceType.KNOWLEDGE, String::valueOf,
                new HybridSearchExecutor.Branches<String>(
                        (vector, candidates) -> Mono.just(List.of()),
                        (vector, candidates) -> Mono.just(List.of("a", "b")))).block();
    }

    @Test
    void theWarningOfADegradationNamesTheReasonButNeverTheQuery(CapturedOutput output) {
        degradedSearch();

        assertThat(output.getAll()).contains("Hybrid search degraded").contains("EMBEDDING_FAILURE")
                .doesNotContain("zxqv").doesNotContain("centinela").doesNotContain("4711");
    }

    @Test
    void noMetricNameOrTagHoldsTheQueryOrItsTerms() {
        degradedSearch();

        String everything = registry.getMeters().stream().map(Meter::getId)
                .map(id -> id.getName() + id.getTags()).reduce("", String::concat);

        assertThat(everything).contains("retrieval.search.hybrid").contains("degraded_lexical_only")
                .doesNotContain("zxqv").doesNotContain("centinela").doesNotContain("4711").doesNotContain("boleto");
    }
}
