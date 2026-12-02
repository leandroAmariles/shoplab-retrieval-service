package com.shoplab.retrieval.infrastructure.in.rest.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/**
 * Answer of the knowledge search. The fields after {@code results} exist only in the hybrid mode and are omitted
 * otherwise.
 *
 * @param model             embedding model the search compared with
 * @param results           chunks from the closest to the farthest, in the order the search returned them
 * @param mode              strategy that produced the results ({@code HYBRID})
 * @param degraded          one of the two branches was unavailable and the results come from the other
 * @param degradationReason why, when degraded
 * @param vectorCandidates  candidates of the vector branch before fusion
 * @param lexicalCandidates candidates of the full-text branch before fusion
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record KnowledgeSearchResponse(String model, List<KnowledgeSearchHitResponse> results, String mode,
        Boolean degraded, String degradationReason, Integer vectorCandidates, Integer lexicalCandidates) {

    public KnowledgeSearchResponse(String model, List<KnowledgeSearchHitResponse> results) {
        this(model, results, null, null, null, null, null);
    }
}
