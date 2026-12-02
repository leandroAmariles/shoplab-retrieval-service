package com.shoplab.retrieval.domain.model;

import com.shoplab.retrieval.domain.model.enums.DegradationReason;
import com.shoplab.retrieval.domain.model.enums.SearchMode;
import java.util.List;

/**
 * What a search answers, with how it was answered (specs/LAB-35).
 *
 * @param hits              results in the order the search ranked them
 * @param mode              strategy that produced them
 * @param degraded          one branch of a hybrid search was unavailable and the results come from the other
 * @param reason            why, when degraded
 * @param vectorCandidates  candidates of the vector branch before fusion
 * @param lexicalCandidates candidates of the full-text branch before fusion
 */
public record HybridSearchOutcome<T>(List<FusedHit<T>> hits, SearchMode mode, boolean degraded,
        DegradationReason reason, int vectorCandidates, int lexicalCandidates) {

    public HybridSearchOutcome {
        hits = hits == null ? List.of() : List.copyOf(hits);
        mode = mode == null ? SearchMode.HYBRID : mode;
    }

    /** Both branches answered. */
    public static <T> HybridSearchOutcome<T> complete(List<FusedHit<T>> hits, int vectorCandidates,
            int lexicalCandidates) {
        return new HybridSearchOutcome<>(hits, SearchMode.HYBRID, false, null, vectorCandidates, lexicalCandidates);
    }

    /** One branch was unavailable. */
    public static <T> HybridSearchOutcome<T> degraded(List<FusedHit<T>> hits, DegradationReason reason,
            int vectorCandidates, int lexicalCandidates) {
        return new HybridSearchOutcome<>(hits, SearchMode.HYBRID, true, reason, vectorCandidates, lexicalCandidates);
    }
}
