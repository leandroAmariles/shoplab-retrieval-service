package com.shoplab.retrieval.domain.model;

import com.shoplab.retrieval.domain.service.LexicalNormalizer;
import java.time.Duration;
import java.util.List;

/**
 * Validated settings of the hybrid search (specs/LAB-35).
 *
 * @param rrfK                smoothing constant of Reciprocal Rank Fusion
 * @param candidateMultiplier candidates asked of each branch per requested result
 * @param minCandidates       fewest candidates asked of a branch
 * @param maxCandidates       most candidates asked of a branch
 * @param branchTimeout       longest a branch may take
 * @param maxQueryChars       characters of the query the lexical branch analyses
 * @param catalogIgnoredTerms normalized terms the lexical branch of the catalog does not use: every product text
 *                            repeats them, so they match all products
 */
public record RankFusionSettings(int rrfK, int candidateMultiplier, int minCandidates, int maxCandidates,
        Duration branchTimeout, int maxQueryChars, List<String> catalogIgnoredTerms) {

    public RankFusionSettings {
        catalogIgnoredTerms = catalogIgnoredTerms == null ? List.of()
                : catalogIgnoredTerms.stream().map(LexicalNormalizer::normalize).distinct().toList();
    }

    /** Candidates asked of each branch for {@code limit} results: never fewer than {@code limit}. */
    public int candidatesFor(int limit) {
        long wanted = (long) limit * candidateMultiplier;
        int clamped = (int) Math.max(minCandidates, Math.min(wanted, maxCandidates));
        return Math.max(limit, clamped);
    }
}
