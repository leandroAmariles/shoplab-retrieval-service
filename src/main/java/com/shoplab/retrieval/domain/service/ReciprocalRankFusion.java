package com.shoplab.retrieval.domain.service;

import com.shoplab.retrieval.domain.model.FusedHit;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Reciprocal Rank Fusion of the two rankings of a hybrid search (specs/LAB-35, FR-005): the score of a result is the
 * sum, over the rankings that contain it, of {@code 1 / (k + rank)} with ranks starting at 1. It needs only the
 * positions, so the cosine similarities of the vector branch and the text ranks of the lexical one never have to be
 * made comparable. A pure function: the same input always gives the same order and scores.
 */
public final class ReciprocalRankFusion {

    private ReciprocalRankFusion() {
    }

    /**
     * Fuses {@code vector} and {@code lexical}, each best first. A result in both appears once, with the fields of its
     * vector hit. Results are ordered by fused score, then by the best rank either branch gave them, then by key, and
     * cut to {@code limit}.
     */
    public static <T, K extends Comparable<K>> List<FusedHit<T>> fuse(List<T> vector, List<T> lexical,
            Function<T, K> key, int k, int limit) {
        if (limit <= 0) {
            return List.of();
        }
        Map<K, Candidate<T, K>> candidates = new LinkedHashMap<>();
        rank(vector, key, candidates, true);
        rank(lexical, key, candidates, false);
        Comparator<Candidate<T, K>> order = Comparator
                .<Candidate<T, K>>comparingDouble(candidate -> -candidate.score(k))
                .thenComparingInt(Candidate::bestRank)
                .thenComparing(candidate -> candidate.key);
        return candidates.values().stream()
                .sorted(order)
                .limit(limit)
                .map(candidate -> new FusedHit<>(candidate.hit, candidate.score(k), candidate.vectorRank,
                        candidate.lexicalRank))
                .toList();
    }

    /** Records the position of each hit; a key repeated inside one list keeps its best (first) position. */
    private static <T, K extends Comparable<K>> void rank(List<T> hits, Function<T, K> key,
            Map<K, Candidate<T, K>> candidates, boolean vectorBranch) {
        int position = 0;
        for (T hit : hits) {
            position++;
            K id = key.apply(hit);
            Candidate<T, K> candidate = candidates.computeIfAbsent(id, unused -> new Candidate<>(id, hit));
            if (vectorBranch && candidate.vectorRank == null) {
                candidate.vectorRank = position;
            } else if (!vectorBranch && candidate.lexicalRank == null) {
                candidate.lexicalRank = position;
            }
        }
    }

    private static final class Candidate<T, K extends Comparable<K>> {

        private final K key;
        private final T hit;
        private Integer vectorRank;
        private Integer lexicalRank;

        private Candidate(K key, T hit) {
            this.key = key;
            this.hit = hit;
        }

        private double score(int k) {
            double score = 0.0;
            if (vectorRank != null) {
                score += 1.0 / (k + vectorRank);
            }
            if (lexicalRank != null) {
                score += 1.0 / (k + lexicalRank);
            }
            return score;
        }

        private int bestRank() {
            if (vectorRank == null) {
                return lexicalRank;
            }
            return lexicalRank == null ? vectorRank : Math.min(vectorRank, lexicalRank);
        }
    }
}
