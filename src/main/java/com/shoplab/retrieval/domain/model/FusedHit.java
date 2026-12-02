package com.shoplab.retrieval.domain.model;

import com.shoplab.retrieval.domain.model.enums.RetrievalBranch;
import java.util.ArrayList;
import java.util.List;

/**
 * A result of the fusion of the two rankings of a hybrid search.
 *
 * @param hit         the chunk or product; when both branches found it, the one of the vector branch
 * @param fusedScore  Reciprocal Rank Fusion score: orders the results, it is not a similarity
 * @param vectorRank  position (from 1) in the vector ranking, or {@code null} when that branch did not find it
 * @param lexicalRank position (from 1) in the full-text ranking, or {@code null} when that branch did not find it
 */
public record FusedHit<T>(T hit, double fusedScore, Integer vectorRank, Integer lexicalRank) {

    /** The branches that retrieved the hit, vector first. */
    public List<RetrievalBranch> branches() {
        List<RetrievalBranch> branches = new ArrayList<>(2);
        if (vectorRank != null) {
            branches.add(RetrievalBranch.VECTOR);
        }
        if (lexicalRank != null) {
            branches.add(RetrievalBranch.LEXICAL);
        }
        return List.copyOf(branches);
    }
}
