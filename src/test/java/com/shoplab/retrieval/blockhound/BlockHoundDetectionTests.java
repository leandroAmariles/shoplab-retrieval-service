package com.shoplab.retrieval.blockhound;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.application.usecase.HybridSearchExecutor;
import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.domain.model.enums.IndexOutcome;
import com.shoplab.retrieval.shared.infrastructure.out.blocking.BlockingCalls;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.SharedPostgres;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.testcontainers.postgresql.PostgreSQLContainer;
import reactor.blockhound.BlockingOperationError;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

/** Proves that the detection of blocking calls is really active in the test JVM (specs/LAB-111, FR-009). */
class BlockHoundDetectionTests {

    @Test
    void blockingOnANonBlockingSchedulerIsDetected() {
        Mono<Integer> blocking = Mono.fromCallable(() -> {
            Thread.sleep(10);
            return 1;
        }).subscribeOn(Schedulers.parallel());

        StepVerifier.create(blocking)
                .expectErrorSatisfies(error -> assertThat(rootOf(error)).isInstanceOf(BlockingOperationError.class))
                .verify();
    }

    @Test
    void theSameCodeOnTheElasticSchedulerIsAllowed() {
        Mono<Integer> blocking = Mono.fromCallable(() -> {
            Thread.sleep(10);
            return 1;
        }).subscribeOn(Schedulers.boundedElastic());

        StepVerifier.create(blocking).expectNext(1).verifyComplete();
    }

    @Test
    void onlyTheThreeDocumentedExactAllowancesExistAndNoneIsJdbcOrAWildcard() {
        assertThat(HelpdeskBlockHoundIntegration.ALLOWED_BLOCKING_CALLS).hasSize(3).containsOnlyKeys(
                "org.springframework.util.MimeTypeUtils",
                "kotlin.reflect.jvm.internal.impl.builtins.jvm.JvmBuiltInsPackageFragmentProvider",
                "sun.security.provider.NativePRNG$RandomIO");
        HelpdeskBlockHoundIntegration.ALLOWED_BLOCKING_CALLS.forEach((type, method) -> {
            assertThat(type.toLowerCase(java.util.Locale.ROOT)).doesNotContain("jdbc", "sql", "hikari", "*");
            assertThat(method).doesNotContain("*").isNotBlank();
        });
    }

    @Test
    void realJdbcOnANonBlockingSchedulerIsDetected() {
        PostgreSQLContainer postgres = SharedPostgres.instance();
        Mono<Boolean> jdbc = Mono.fromCallable(() -> {
            Properties credentials = new Properties();
            credentials.setProperty("user", postgres.getUsername());
            credentials.setProperty("password", postgres.getPassword());
            try (Connection connection = new org.postgresql.Driver().connect(postgres.getJdbcUrl(), credentials)) {
                return connection.isValid(1);
            }
        }).subscribeOn(Schedulers.parallel());

        StepVerifier.create(jdbc)
                .expectErrorSatisfies(error -> assertThat(rootOf(error)).isInstanceOf(BlockingOperationError.class))
                .verify(Duration.ofSeconds(30));
    }

    /** Answers on the thread that subscribes, so the test decides on which scheduler the branches run. */
    private static EmbeddingPort inlineEmbedding() {
        return new EmbeddingPort() {
            @Override
            public Mono<List<float[]>> embed(List<String> texts, EmbeddingPurpose purpose) {
                return Mono.just(texts.stream().map(DeterministicEmbeddingPort::vectorFor).toList());
            }

            @Override
            public String modelName() {
                return "bge-m3";
            }
        };
    }

    private static HybridSearchExecutor hybridExecutor() {
        EmbeddingMetricsPort silent = new EmbeddingMetricsPort() {
            @Override
            public void recordBatch(IndexOutcome outcome, Duration elapsed) {
            }

            @Override
            public void recordDocument(IndexOutcome outcome) {
            }

            @Override
            public void recordSearch(Duration elapsed) {
            }
        };
        return new HybridSearchExecutor(inlineEmbedding(), silent,
                new RankFusionSettings(60, 4, 20, 200, Duration.ofSeconds(2), 512, List.of()));
    }

    @Test
    void bothBranchesOfAHybridSearchThatGoThroughBlockingCallsNeverBlockTheEventLoop() {
        Mono<?> search = hybridExecutor().execute("boleto", 3, ChunkSourceType.KNOWLEDGE, String::valueOf,
                new HybridSearchExecutor.Branches<String>(
                        (vector, candidates) -> BlockingCalls.call(() -> {
                            Thread.sleep(10);
                            return List.of("a", "b");
                        }),
                        (vector, candidates) -> BlockingCalls.call(() -> {
                            Thread.sleep(10);
                            return List.of("b", "c");
                        }))).subscribeOn(Schedulers.parallel());

        StepVerifier.create(search).expectNextCount(1).verifyComplete();
    }

    @Test
    void aHybridBranchThatBlocksOutsideBlockingCallsIsDetected() {
        Mono<?> search = hybridExecutor().execute("boleto", 3, ChunkSourceType.KNOWLEDGE, String::valueOf,
                new HybridSearchExecutor.Branches<String>(
                        (vector, candidates) -> Mono.fromCallable(() -> {
                            Thread.sleep(10);
                            return List.of("a");
                        }),
                        (vector, candidates) -> Mono.just(List.of("b")))).subscribeOn(Schedulers.parallel());

        StepVerifier.create(search)
                .expectErrorSatisfies(error -> assertThat(rootOf(error)).isInstanceOf(BlockingOperationError.class))
                .verify();
    }

    private static Throwable rootOf(Throwable error) {
        Throwable current = error;
        while (!(current instanceof BlockingOperationError) && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
