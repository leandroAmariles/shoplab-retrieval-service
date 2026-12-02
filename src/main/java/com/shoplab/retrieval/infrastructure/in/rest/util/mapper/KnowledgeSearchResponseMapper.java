package com.shoplab.retrieval.infrastructure.in.rest.util.mapper;

import com.shoplab.retrieval.domain.model.FusedHit;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.infrastructure.in.rest.dto.KnowledgeSearchHitResponse;
import com.shoplab.retrieval.infrastructure.in.rest.dto.KnowledgeSearchResponse;
import java.util.List;

public final class KnowledgeSearchResponseMapper {

    private KnowledgeSearchResponseMapper() {
    }

    /** Keeps the order of the results and drops the identifiers that only matter inside the module. */
    public static KnowledgeSearchResponse toResponse(String model, List<SearchResult> results) {
        return new KnowledgeSearchResponse(model, results.stream().map(KnowledgeSearchResponseMapper::toHit).toList());
    }

    /** The hybrid answer: the same hits plus how they were found and whether a branch was unavailable. */
    public static KnowledgeSearchResponse toHybridResponse(String model, HybridSearchOutcome<SearchResult> outcome) {
        return new KnowledgeSearchResponse(model,
                outcome.hits().stream().map(KnowledgeSearchResponseMapper::toHybridHit).toList(),
                outcome.mode().name(), outcome.degraded(),
                outcome.reason() == null ? null : outcome.reason().name(),
                outcome.vectorCandidates(), outcome.lexicalCandidates());
    }

    private static KnowledgeSearchHitResponse toHit(SearchResult result) {
        return new KnowledgeSearchHitResponse(result.source(), result.title(), result.section(), result.position(),
                result.score(), result.text());
    }

    private static KnowledgeSearchHitResponse toHybridHit(FusedHit<SearchResult> fused) {
        SearchResult result = fused.hit();
        return new KnowledgeSearchHitResponse(result.source(), result.title(), result.section(), result.position(),
                result.score(), result.text(), fused.fusedScore(),
                fused.branches().stream().map(Enum::name).toList());
    }
}
