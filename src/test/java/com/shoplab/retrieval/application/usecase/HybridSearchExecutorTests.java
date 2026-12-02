package com.shoplab.retrieval.application.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.domain.model.FusedHit;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.DegradationReason;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.domain.model.enums.IndexOutcome;
import com.shoplab.retrieval.domain.model.enums.RetrievalBranch;
import com.shoplab.retrieval.domain.model.enums.SearchMode;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

class HybridSearchExecutorTests {

    private record Item(String id) {
    }

    private static final int LIMIT = 3;

    private final DeterministicEmbeddingPort embedding = new DeterministicEmbeddingPort("bge-m3");
    private final RecordingMetrics metrics = new RecordingMetrics();
    private final RankFusionSettings settings = new RankFusionSettings(60, 4, 20, 200, Duration.ofMillis(500), 512,
            List.of());
    private final AtomicInteger requestedVectorCandidates = new AtomicInteger();
    private final AtomicInteger requestedLexicalCandidates = new AtomicInteger();
    private final AtomicReference<float[]> lexicalVector = new AtomicReference<>();
    private final AtomicInteger vectorCalls = new AtomicInteger();

    private HybridSearchExecutor executor;

    @BeforeEach
    void setUp() {
        executor = new HybridSearchExecutor(embedding, metrics, settings);
    }

    private static List<Item> items(String... ids) {
        return java.util.Arrays.stream(ids).map(Item::new).toList();
    }

    private static List<String> ids(HybridSearchOutcome<Item> outcome) {
        return outcome.hits().stream().map(hit -> hit.hit().id()).toList();
    }

    private HybridSearchExecutor.Branches<Item> branches(Mono<List<Item>> vector, Mono<List<Item>> lexical) {
        return new HybridSearchExecutor.Branches<>(
                (queryVector, candidates) -> {
                    vectorCalls.incrementAndGet();
                    requestedVectorCandidates.set(candidates);
                    return vector;
                },
                (queryVector, candidates) -> {
                    lexicalVector.set(queryVector);
                    requestedLexicalCandidates.set(candidates);
                    return lexical;
                });
    }

    private HybridSearchOutcome<Item> run(Mono<List<Item>> vector, Mono<List<Item>> lexical) {
        return executor.execute("pago con boleto", LIMIT, ChunkSourceType.KNOWLEDGE, Item::id,
                branches(vector, lexical)).block();
    }

    @Test
    void fusesBothBranchesWithoutDuplicates() {
        HybridSearchOutcome<Item> outcome = run(Mono.just(items("a", "b", "c")), Mono.just(items("d", "a")));

        assertThat(ids(outcome)).containsExactly("a", "d", "b");
        assertThat(outcome.mode()).isEqualTo(SearchMode.HYBRID);
        assertThat(outcome.degraded()).isFalse();
        assertThat(outcome.reason()).isNull();
        assertThat(outcome.vectorCandidates()).isEqualTo(3);
        assertThat(outcome.lexicalCandidates()).isEqualTo(2);
        assertThat(outcome.hits().getFirst().branches())
                .containsExactly(RetrievalBranch.VECTOR, RetrievalBranch.LEXICAL);
    }

    @Test
    void anEmptyLexicalBranchKeepsTheOrderOfTheVectorBranch() {
        HybridSearchOutcome<Item> outcome = run(Mono.just(items("a", "b", "c", "d")), Mono.just(List.of()));

        assertThat(ids(outcome)).containsExactly("a", "b", "c");
        assertThat(outcome.degraded()).isFalse();
    }

    @Test
    void anEmptyVectorBranchGivesTheLexicalResults() {
        HybridSearchOutcome<Item> outcome = run(Mono.just(List.of()), Mono.just(items("x", "y")));

        assertThat(ids(outcome)).containsExactly("x", "y");
        assertThat(outcome.degraded()).isFalse();
    }

    @Test
    void neverReturnsMoreThanTheLimit() {
        HybridSearchOutcome<Item> outcome = run(Mono.just(items("a", "b", "c", "d", "e")),
                Mono.just(items("f", "g", "h", "i")));

        assertThat(outcome.hits()).hasSize(LIMIT);
    }

    @Test
    void asksEachBranchForTheCandidatesOfTheLimitNotForTheLimit() {
        run(Mono.just(items("a")), Mono.just(items("b")));

        assertThat(requestedVectorCandidates.get()).isEqualTo(settings.candidatesFor(LIMIT)).isEqualTo(20);
        assertThat(requestedLexicalCandidates.get()).isEqualTo(20);
        assertThat(lexicalVector.get()).isNotNull().hasSize(1024);
    }

    @Test
    void twoRunsGiveTheSameResult() {
        HybridSearchOutcome<Item> first = run(Mono.just(items("a", "b", "c")), Mono.just(items("c", "d")));
        HybridSearchOutcome<Item> second = run(Mono.just(items("a", "b", "c")), Mono.just(items("c", "d")));

        assertThat(second).isEqualTo(first);
    }

    @Test
    void workForProductsWithAStringKey() {
        HybridSearchOutcome<String> outcome = executor.execute("zapatillas", 5, ChunkSourceType.PRODUCT,
                product -> product, new HybridSearchExecutor.Branches<String>(
                        (vector, candidates) -> Mono.just(List.of("p1", "p2")),
                        (vector, candidates) -> Mono.just(List.of("p2", "p3")))).block();

        assertThat(outcome.hits()).extracting(FusedHit::hit).containsExactly("p2", "p1", "p3");
    }

    @Test
    void anEmbeddingFailureAnswersWithTheLexicalBranchAndSaysSo() {
        embedding.failAlways(ResponseCodeEnum.EMBEDDING_SERVICE_UNAVAILABLE);

        HybridSearchOutcome<Item> outcome = run(Mono.just(items("v")), Mono.just(items("x", "y")));

        assertThat(ids(outcome)).containsExactly("x", "y");
        assertThat(outcome.degraded()).isTrue();
        assertThat(outcome.reason()).isEqualTo(DegradationReason.EMBEDDING_FAILURE);
        assertThat(vectorCalls.get()).isZero();
        assertThat(lexicalVector.get()).isNull();
        assertThat(outcome.vectorCandidates()).isZero();
        assertThat(metrics.degradations).containsExactly(DegradationReason.EMBEDDING_FAILURE);
        assertThat(metrics.searches).containsExactly("knowledge:degraded_lexical_only");
    }

    @Test
    void anEmbeddingServiceErrorAlsoDegrades() {
        embedding.failAlways(ResponseCodeEnum.EMBEDDING_SERVICE_FAILED);

        assertThat(run(Mono.just(items("v")), Mono.just(items("x"))).reason())
                .isEqualTo(DegradationReason.EMBEDDING_FAILURE);
    }

    @Test
    void anExhaustedBudgetDegrades() {
        embedding.failAlways(ResponseCodeEnum.EMBEDDING_BUDGET_EXCEEDED);

        HybridSearchOutcome<Item> outcome = run(Mono.just(items("v")), Mono.just(items("x")));

        assertThat(outcome.degraded()).isTrue();
        assertThat(outcome.reason()).isEqualTo(DegradationReason.EMBEDDING_BUDGET);
    }

    @Test
    void anEmbeddingThatTakesTooLongDegrades() {
        EmbeddingPort slow = new EmbeddingPort() {
            @Override
            public Mono<List<float[]>> embed(List<String> input, EmbeddingPurpose purpose) {
                return Mono.never();
            }

            @Override
            public String modelName() {
                return "bge-m3";
            }
        };
        RankFusionSettings quick = new RankFusionSettings(60, 4, 20, 200, Duration.ofMillis(50), 512, List.of());

        HybridSearchOutcome<Item> outcome = new HybridSearchExecutor(slow, metrics, quick)
                .execute("q", LIMIT, ChunkSourceType.KNOWLEDGE, Item::id,
                        branches(Mono.just(items("v")), Mono.just(items("x")))).block();

        assertThat(outcome.degraded()).isTrue();
        assertThat(outcome.reason()).isEqualTo(DegradationReason.EMBEDDING_TIMEOUT);
        assertThat(ids(outcome)).containsExactly("x");
    }

    @Test
    void aWrongVectorSizeIsAConfigurationDefectAndIsNeverHidden() {
        embedding.failAlways(ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH);

        assertThatThrownBy(() -> run(Mono.just(items("v")), Mono.just(items("x"))))
                .isInstanceOfSatisfying(HelpdeskException.class, failure -> assertThat(failure.getResponseCode())
                        .isEqualTo(ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH));
        assertThat(metrics.degradations).isEmpty();
    }

    @Test
    void anEmbeddingFailureWithNothingFoundByTextKeepsTheEmbeddingError() {
        embedding.failAlways(ResponseCodeEnum.EMBEDDING_SERVICE_UNAVAILABLE);

        assertThatThrownBy(() -> run(Mono.just(items("v")), Mono.just(List.of())))
                .isInstanceOfSatisfying(HelpdeskException.class, failure -> assertThat(failure.getResponseCode())
                        .isEqualTo(ResponseCodeEnum.EMBEDDING_SERVICE_UNAVAILABLE));
        assertThat(metrics.degradations).isEmpty();
    }

    @Test
    void aLexicalFailureAnswersWithTheVectorBranchAndSaysSo() {
        HybridSearchOutcome<Item> outcome = run(Mono.just(items("a", "b")),
                Mono.error(ExceptionUtil.technical(ResponseCodeEnum.DATABASE_UNAVAILABLE, new RuntimeException())));

        assertThat(ids(outcome)).containsExactly("a", "b");
        assertThat(outcome.degraded()).isTrue();
        assertThat(outcome.reason()).isEqualTo(DegradationReason.LEXICAL_FAILURE);
        assertThat(outcome.lexicalCandidates()).isZero();
        assertThat(outcome.vectorCandidates()).isEqualTo(2);
        assertThat(metrics.degradations).containsExactly(DegradationReason.LEXICAL_FAILURE);
        assertThat(metrics.searches).containsExactly("knowledge:degraded_vector_only");
    }

    @Test
    void aLexicalBranchThatTakesTooLongIsLeftOut() {
        RankFusionSettings quick = new RankFusionSettings(60, 4, 20, 200, Duration.ofMillis(50), 512, List.of());

        HybridSearchOutcome<Item> outcome = new HybridSearchExecutor(embedding, metrics, quick)
                .execute("q", LIMIT, ChunkSourceType.KNOWLEDGE, Item::id,
                        branches(Mono.just(items("a")), Mono.never())).block();

        assertThat(outcome.reason()).isEqualTo(DegradationReason.LEXICAL_TIMEOUT);
        assertThat(ids(outcome)).containsExactly("a");
    }

    @Test
    void aVectorFailureIsNotHiddenEvenIfTheLexicalBranchAnswered() {
        assertThatThrownBy(() -> run(
                Mono.error(ExceptionUtil.technical(ResponseCodeEnum.DATABASE_UNAVAILABLE, new RuntimeException())),
                Mono.just(items("x"))))
                .isInstanceOfSatisfying(HelpdeskException.class, failure -> assertThat(failure.getResponseCode())
                        .isEqualTo(ResponseCodeEnum.DATABASE_UNAVAILABLE));
    }

    @Test
    void recordsTheDurationOfEachBranchAndWhereTheResultsCameFrom() {
        run(Mono.just(items("a", "b", "c")), Mono.just(items("d", "c", "e")));

        assertThat(metrics.branches).containsExactlyInAnyOrder("vector:knowledge", "lexical:knowledge");
        assertThat(metrics.contributions).containsEntry("knowledge:both", 1)
                .containsEntry("knowledge:vector_only", 1).containsEntry("knowledge:lexical_only", 1);
        assertThat(metrics.searches).containsExactly("knowledge:fused");
    }

    private static final class RecordingMetrics implements EmbeddingMetricsPort {

        private final List<String> branches = new ArrayList<>();
        private final Map<String, Integer> contributions = new ConcurrentHashMap<>();
        private final List<String> searches = new ArrayList<>();
        private final List<DegradationReason> degradations = new ArrayList<>();

        @Override
        public void recordBatch(IndexOutcome outcome, Duration elapsed) {
        }

        @Override
        public void recordDocument(IndexOutcome outcome) {
        }

        @Override
        public void recordSearch(Duration elapsed) {
        }

        @Override
        public synchronized void recordHybridBranch(RetrievalBranch branch, ChunkSourceType sourceType,
                Duration elapsed) {
            branches.add(branch.name().toLowerCase() + ":" + sourceType.name().toLowerCase());
        }

        @Override
        public void recordHybridContribution(ChunkSourceType sourceType, String contribution, int count) {
            contributions.put(sourceType.name().toLowerCase() + ":" + contribution, count);
        }

        @Override
        public void recordHybridSearch(ChunkSourceType sourceType, String outcome) {
            searches.add(sourceType.name().toLowerCase() + ":" + outcome);
        }

        @Override
        public void recordHybridDegraded(DegradationReason reason) {
            degradations.add(reason);
        }
    }
}
