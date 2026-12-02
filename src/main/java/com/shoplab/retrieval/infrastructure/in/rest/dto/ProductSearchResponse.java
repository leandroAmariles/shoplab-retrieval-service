package com.shoplab.retrieval.infrastructure.in.rest.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/**
 * Answer of the product search. The fields after {@code results} exist only in the hybrid mode and are omitted
 * otherwise.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ProductSearchResponse(String model, List<ProductSearchHitResponse> results, String mode,
        Boolean degraded, String degradationReason, Integer vectorCandidates, Integer lexicalCandidates) {

    public ProductSearchResponse(String model, List<ProductSearchHitResponse> results) {
        this(model, results, null, null, null, null, null);
    }
}
