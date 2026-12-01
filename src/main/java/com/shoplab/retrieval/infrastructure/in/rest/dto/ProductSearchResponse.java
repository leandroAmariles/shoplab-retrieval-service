package com.shoplab.retrieval.infrastructure.in.rest.dto;

import java.util.List;

public record ProductSearchResponse(String model, List<ProductSearchHitResponse> results) {
}
