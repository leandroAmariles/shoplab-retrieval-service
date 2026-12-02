package com.shoplab.retrieval.config;

import com.shoplab.retrieval.domain.model.RankFusionSettings;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings of the hybrid search under {@code shoplab.retrieval.hybrid} (specs/LAB-35). A value out of range stops the
 * start naming the property.
 *
 * @param rrfK                smoothing constant of Reciprocal Rank Fusion (from 1 to 1000, default 60)
 * @param candidateMultiplier candidates per requested result asked of each branch (from 1 to 10, default 4)
 * @param minCandidates       fewest candidates asked of a branch (from 1 to 200, default 20)
 * @param maxCandidates       most candidates asked of a branch (at least the largest limit, 50, and at least
 *                            {@code minCandidates}; default 200)
 * @param branchTimeout       longest a branch may take (above zero, default 5 seconds)
 * @param maxQueryChars       characters of the query the lexical branch analyses (from 16 to 4000, default 512)
 * @param catalogIgnoredTerms terms the lexical branch of the catalog ignores
 */
@ConfigurationProperties("shoplab.retrieval.hybrid")
public record RetrievalHybridProperties(Integer rrfK, Integer candidateMultiplier, Integer minCandidates,
        Integer maxCandidates, Duration branchTimeout, Integer maxQueryChars, List<String> catalogIgnoredTerms) {

    private static final int MAX_RRF_K = 1000;
    private static final int MAX_MULTIPLIER = 10;
    private static final int MAX_MIN_CANDIDATES = 200;
    private static final int MIN_QUERY_CHARS = 16;
    private static final int MAX_QUERY_CHARS = 4000;
    private static final Duration DEFAULT_BRANCH_TIMEOUT = Duration.ofSeconds(5);
    private static final List<String> DEFAULT_IGNORED_TERMS = List.of("producto", "catalogo", "categoria", "precio",
            "referencia", "brl", "disponibilidad", "stock", "unidades", "agotado");

    public RetrievalHybridProperties {
        rrfK = rrfK == null ? RetrievalConstants.DEFAULT_RRF_K : rrfK;
        candidateMultiplier = candidateMultiplier == null
                ? RetrievalConstants.DEFAULT_CANDIDATE_MULTIPLIER : candidateMultiplier;
        minCandidates = minCandidates == null ? RetrievalConstants.MIN_CANDIDATES : minCandidates;
        maxCandidates = maxCandidates == null ? RetrievalConstants.MAX_CANDIDATES : maxCandidates;
        branchTimeout = branchTimeout == null ? DEFAULT_BRANCH_TIMEOUT : branchTimeout;
        maxQueryChars = maxQueryChars == null ? RetrievalConstants.MAX_QUERY_CHARS : maxQueryChars;
        catalogIgnoredTerms = catalogIgnoredTerms == null || catalogIgnoredTerms.isEmpty()
                ? DEFAULT_IGNORED_TERMS : List.copyOf(catalogIgnoredTerms);
        requireBetween("rrf-k", rrfK, 1, MAX_RRF_K);
        requireBetween("candidate-multiplier", candidateMultiplier, 1, MAX_MULTIPLIER);
        requireBetween("min-candidates", minCandidates, 1, MAX_MIN_CANDIDATES);
        if (maxCandidates < RetrievalConstants.MAX_SEARCH_LIMIT || maxCandidates < minCandidates) {
            throw new IllegalArgumentException("shoplab.retrieval.hybrid.max-candidates must be at least "
                    + RetrievalConstants.MAX_SEARCH_LIMIT + " and at least min-candidates (" + minCandidates
                    + ") but was " + maxCandidates);
        }
        if (branchTimeout.isZero() || branchTimeout.isNegative()) {
            throw new IllegalArgumentException("shoplab.retrieval.hybrid.branch-timeout must be above zero but was "
                    + branchTimeout);
        }
        requireBetween("max-query-chars", maxQueryChars, MIN_QUERY_CHARS, MAX_QUERY_CHARS);
    }

    public RankFusionSettings settings() {
        return new RankFusionSettings(rrfK, candidateMultiplier, minCandidates, maxCandidates, branchTimeout,
                maxQueryChars, catalogIgnoredTerms);
    }

    public static RetrievalHybridProperties defaults() {
        return new RetrievalHybridProperties(null, null, null, null, null, null, null);
    }

    private static void requireBetween(String name, int value, int min, int max) {
        if (value < min || value > max) {
            throw new IllegalArgumentException("shoplab.retrieval.hybrid." + name + " must be between " + min
                    + " and " + max + " but was " + value);
        }
    }
}
