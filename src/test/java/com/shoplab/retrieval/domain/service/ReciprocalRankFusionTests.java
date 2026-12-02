package com.shoplab.retrieval.domain.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import com.shoplab.retrieval.domain.model.FusedHit;
import com.shoplab.retrieval.domain.model.enums.RetrievalBranch;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReciprocalRankFusionTests {

    private static final int K = 60;

    private record Hit(String id, String origin) {
        Hit(String id) {
            this(id, "unset");
        }
    }

    private static List<FusedHit<Hit>> fuse(List<Hit> vector, List<Hit> lexical, int limit) {
        return ReciprocalRankFusion.fuse(vector, lexical, Hit::id, K, limit);
    }

    private static List<String> ids(List<FusedHit<Hit>> fused) {
        return fused.stream().map(hit -> hit.hit().id()).toList();
    }

    @Test
    void aChunkInBothListsAppearsOnceWithAHigherScoreThanOneInASingleBranchAtTheSamePosition() {
        List<FusedHit<Hit>> fused = fuse(List.of(new Hit("a"), new Hit("b")), List.of(new Hit("c"), new Hit("a")), 10);

        assertThat(ids(fused)).containsExactly("a", "c", "b");
        assertThat(fused.get(0).fusedScore()).isCloseTo(1.0 / (K + 1) + 1.0 / (K + 2), within(1e-12));
        assertThat(fused.get(0).vectorRank()).isEqualTo(1);
        assertThat(fused.get(0).lexicalRank()).isEqualTo(2);
        assertThat(fused.get(0).branches()).containsExactly(RetrievalBranch.VECTOR, RetrievalBranch.LEXICAL);
        assertThat(fused.get(0).fusedScore()).isGreaterThan(fused.get(2).fusedScore());
    }

    @Test
    void aChunkInBothListsKeepsTheFieldsOfTheVectorHit() {
        List<FusedHit<Hit>> fused = fuse(List.of(new Hit("a", "vector")), List.of(new Hit("a", "lexical")), 5);

        assertThat(fused).hasSize(1);
        assertThat(fused.get(0).hit().origin()).isEqualTo("vector");
    }

    @Test
    void withOnlyTheVectorBranchTheOrderIsKept() {
        List<FusedHit<Hit>> fused = fuse(List.of(new Hit("a"), new Hit("b"), new Hit("c")), List.of(), 10);

        assertThat(ids(fused)).containsExactly("a", "b", "c");
        assertThat(fused).allSatisfy(hit -> {
            assertThat(hit.lexicalRank()).isNull();
            assertThat(hit.branches()).containsExactly(RetrievalBranch.VECTOR);
        });
    }

    @Test
    void withOnlyTheLexicalBranchTheOrderIsKept() {
        List<FusedHit<Hit>> fused = fuse(List.of(), List.of(new Hit("x"), new Hit("y")), 10);

        assertThat(ids(fused)).containsExactly("x", "y");
        assertThat(fused.get(0).branches()).containsExactly(RetrievalBranch.LEXICAL);
        assertThat(fused.get(0).vectorRank()).isNull();
    }

    @Test
    void bothListsEmptyGiveNothing() {
        assertThat(fuse(List.of(), List.of(), 5)).isEmpty();
    }

    @Test
    void aTieIsBrokenByTheBestRankOfEitherBranchAndThenByKey() {
        // b: vector rank 2; c: lexical rank 2 -> same score and same best rank -> key ascending.
        // a: vector rank 1, lexical rank 3 and d: vector rank 3, lexical rank 1 -> equal score, best rank 1, key order.
        List<FusedHit<Hit>> fused = fuse(
                List.of(new Hit("a"), new Hit("b"), new Hit("d")),
                List.of(new Hit("d"), new Hit("c"), new Hit("a")), 10);

        assertThat(ids(fused)).containsExactly("a", "d", "b", "c");
    }

    @Test
    void aDuplicateInsideOneListCountsOnlyItsBestPosition() {
        List<FusedHit<Hit>> fused = fuse(List.of(new Hit("a"), new Hit("b"), new Hit("a")), List.of(), 10);

        assertThat(ids(fused)).containsExactly("a", "b");
        assertThat(fused.get(0).vectorRank()).isEqualTo(1);
    }

    @Test
    void theResultIsCutToTheLimit() {
        List<FusedHit<Hit>> fused = fuse(List.of(new Hit("a"), new Hit("b"), new Hit("c")),
                List.of(new Hit("d"), new Hit("e")), 3);

        assertThat(fused).hasSize(3);
    }

    @Test
    void aLimitOfZeroGivesNothing() {
        assertThat(fuse(List.of(new Hit("a")), List.of(new Hit("b")), 0)).isEmpty();
    }

    @Test
    void twoRunsWithTheSameInputGiveTheSameOrderAndScores() {
        List<Hit> vector = List.of(new Hit("a"), new Hit("b"), new Hit("c"));
        List<Hit> lexical = List.of(new Hit("c"), new Hit("d"), new Hit("a"));

        List<FusedHit<Hit>> first = fuse(vector, lexical, 10);
        List<FusedHit<Hit>> second = fuse(vector, lexical, 10);

        assertThat(second).isEqualTo(first);
    }
}
