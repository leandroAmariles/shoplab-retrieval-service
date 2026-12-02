package com.shoplab.retrieval.application.usecase;

import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.domain.model.FusedHit;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.DegradationReason;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.domain.model.enums.RetrievalBranch;
import com.shoplab.retrieval.domain.service.ReciprocalRankFusion;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Runs the two branches of a hybrid search and fuses their rankings (specs/LAB-35). The same orchestration serves the
 * knowledge base and the catalog: what differs is only the branches and the key that identifies a result.
 *
 * <p>The query is embedded once, then the vector and the full-text branches run in parallel, each with its own time
 * limit. A branch that is unavailable does not fail the search when the other can answer: the outcome says so
 * ({@code degraded}) and why. A wrong vector size is a configuration defect and is never hidden. Neither the text of
 * the query nor of any result is logged or used as a metric label.
 */
@Component
public class HybridSearchExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(HybridSearchExecutor.class);

    /** Finds the closest results to the query vector, best first. */
    @FunctionalInterface
    public interface VectorBranch<T> {
        Mono<List<T>> search(float[] queryVector, int candidates);
    }

    /**
     * Finds the results that share terms with the query, best first. {@code queryVector} is {@code null} when the
     * embedding model was unavailable.
     */
    @FunctionalInterface
    public interface LexicalBranch<T> {
        Mono<List<T>> search(float[] queryVector, int candidates);
    }

    /** The two ways of searching one kind of result. */
    public record Branches<T>(VectorBranch<T> vector, LexicalBranch<T> lexical) {
    }

    private final EmbeddingPort embedding;
    private final EmbeddingMetricsPort metrics;
    private final RankFusionSettings settings;

    @Autowired
    public HybridSearchExecutor(EmbeddingPort embedding, EmbeddingMetricsPort metrics,
            RetrievalHybridProperties properties) {
        this(embedding, metrics, properties.settings());
    }

    public HybridSearchExecutor(EmbeddingPort embedding, EmbeddingMetricsPort metrics, RankFusionSettings settings) {
        this.embedding = embedding;
        this.metrics = metrics;
        this.settings = settings;
    }

    /**
     * @param query      text of the search, already validated
     * @param limit      results to return
     * @param sourceType what is searched; only labels the metrics
     * @param key        identifies a result so one found by both branches appears once
     */
    public <T, K extends Comparable<K>> Mono<HybridSearchOutcome<T>> execute(String query, int limit,
            ChunkSourceType sourceType, Function<T, K> key, Branches<T> branches) {
        int candidates = settings.candidatesFor(limit);
        return Mono.defer(() -> embed(query))
                .flatMap(embedded -> embedded.vector() == null
                        ? lexicalOnly(embedded, limit, candidates, sourceType, key, branches)
                        : bothBranches(embedded.vector(), limit, candidates, sourceType, key, branches));
    }

    private Mono<EmbeddedQuery> embed(String query) {
        return embedding.embed(List.of(query), EmbeddingPurpose.SEARCH_QUERY)
                .timeout(settings.branchTimeout())
                .map(vectors -> new EmbeddedQuery(vectors.get(0), null, null))
                .onErrorResume(error -> {
                    DegradationReason reason = embeddingReason(error);
                    return reason == null ? Mono.error(error) : Mono.just(new EmbeddedQuery(null, reason, error));
                });
    }

    private <T, K extends Comparable<K>> Mono<HybridSearchOutcome<T>> bothBranches(float[] vector, int limit,
            int candidates, ChunkSourceType sourceType, Function<T, K> key, Branches<T> branches) {
        Mono<BranchResult<T>> vectorBranch = timed(RetrievalBranch.VECTOR, sourceType,
                () -> branches.vector().search(vector, candidates));
        Mono<BranchResult<T>> lexicalBranch = timed(RetrievalBranch.LEXICAL, sourceType,
                () -> branches.lexical().search(vector, candidates));
        return Mono.zip(vectorBranch, lexicalBranch).flatMap(results -> {
            BranchResult<T> vectorResult = results.getT1();
            BranchResult<T> lexicalResult = results.getT2();
            if (vectorResult.error() != null) {
                return Mono.error(vectorResult.error());
            }
            if (lexicalResult.error() != null) {
                DegradationReason reason = lexicalResult.error() instanceof TimeoutException
                        ? DegradationReason.LEXICAL_TIMEOUT : DegradationReason.LEXICAL_FAILURE;
                return Mono.just(finish(HybridSearchOutcome.degraded(
                        fuse(vectorResult.hits(), List.of(), key, limit), reason, vectorResult.hits().size(), 0),
                        sourceType));
            }
            return Mono.just(finish(HybridSearchOutcome.complete(
                    fuse(vectorResult.hits(), lexicalResult.hits(), key, limit), vectorResult.hits().size(),
                    lexicalResult.hits().size()), sourceType));
        });
    }

    /**
     * Without a query vector only the full-text branch can answer. If it finds nothing there is no branch to answer
     * from, so the embedding error stands: an empty list would claim "nothing relevant" when half the search never ran.
     */
    private <T, K extends Comparable<K>> Mono<HybridSearchOutcome<T>> lexicalOnly(EmbeddedQuery embedded, int limit,
            int candidates, ChunkSourceType sourceType, Function<T, K> key, Branches<T> branches) {
        return timed(RetrievalBranch.LEXICAL, sourceType, () -> branches.lexical().search(null, candidates))
                .flatMap(result -> {
                    if (result.error() != null || result.hits().isEmpty()) {
                        return Mono.error(embedded.error());
                    }
                    return Mono.just(finish(HybridSearchOutcome.degraded(
                            fuse(List.of(), result.hits(), key, limit), embedded.reason(), 0, result.hits().size()),
                            sourceType));
                });
    }

    private <T, K extends Comparable<K>> List<FusedHit<T>> fuse(List<T> vector, List<T> lexical, Function<T, K> key,
            int limit) {
        return ReciprocalRankFusion.fuse(vector, lexical, key, settings.rrfK(), limit);
    }

    /** Runs a branch with its time limit and records how long it took; a failure becomes data, not a signal. */
    private <T> Mono<BranchResult<T>> timed(RetrievalBranch branch, ChunkSourceType sourceType,
            java.util.function.Supplier<Mono<List<T>>> search) {
        return Mono.defer(() -> {
            long startedAt = System.nanoTime();
            return search.get()
                    .timeout(settings.branchTimeout())
                    .map(hits -> new BranchResult<>(hits, null))
                    .onErrorResume(error -> Mono.just(new BranchResult<T>(List.of(), error)))
                    .doFinally(signal -> metrics.recordHybridBranch(branch, sourceType,
                            Duration.ofNanos(System.nanoTime() - startedAt)));
        });
    }

    private <T> HybridSearchOutcome<T> finish(HybridSearchOutcome<T> outcome, ChunkSourceType sourceType) {
        int both = 0;
        int vectorOnly = 0;
        int lexicalOnly = 0;
        for (FusedHit<T> hit : outcome.hits()) {
            if (hit.vectorRank() != null && hit.lexicalRank() != null) {
                both++;
            } else if (hit.vectorRank() != null) {
                vectorOnly++;
            } else {
                lexicalOnly++;
            }
        }
        recordContribution(sourceType, "both", both);
        recordContribution(sourceType, "vector_only", vectorOnly);
        recordContribution(sourceType, "lexical_only", lexicalOnly);
        metrics.recordHybridSearch(sourceType, outcomeTag(outcome));
        if (outcome.degraded()) {
            metrics.recordHybridDegraded(outcome.reason());
            LOG.warn("Hybrid search degraded: source_type={}, reason={}, results={}", sourceType, outcome.reason(),
                    outcome.hits().size());
        }
        return outcome;
    }

    /** The branch that answered: a model that failed leaves the lexical one, a lexical failure the vector one. */
    private static String outcomeTag(HybridSearchOutcome<?> outcome) {
        if (!outcome.degraded()) {
            return RetrievalConstants.HYBRID_OUTCOME_FUSED;
        }
        return outcome.reason().isEmbeddingFailure() ? RetrievalConstants.HYBRID_OUTCOME_LEXICAL_ONLY
                : RetrievalConstants.HYBRID_OUTCOME_VECTOR_ONLY;
    }

    private void recordContribution(ChunkSourceType sourceType, String contribution, int count) {
        if (count > 0) {
            metrics.recordHybridContribution(sourceType, contribution, count);
        }
    }

    /** Only a model that is down, slow or out of budget degrades the search; any other failure is shown. */
    private static DegradationReason embeddingReason(Throwable error) {
        if (error instanceof TimeoutException) {
            return DegradationReason.EMBEDDING_TIMEOUT;
        }
        if (error instanceof HelpdeskException failure) {
            return switch (failure.getResponseCode()) {
                case EMBEDDING_SERVICE_UNAVAILABLE, EMBEDDING_SERVICE_FAILED -> DegradationReason.EMBEDDING_FAILURE;
                case EMBEDDING_BUDGET_EXCEEDED -> DegradationReason.EMBEDDING_BUDGET;
                default -> null;
            };
        }
        return null;
    }

    private record EmbeddedQuery(float[] vector, DegradationReason reason, Throwable error) {
    }

    private record BranchResult<T>(List<T> hits, Throwable error) {
    }
}
