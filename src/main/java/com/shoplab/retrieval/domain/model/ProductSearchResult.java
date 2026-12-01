package com.shoplab.retrieval.domain.model;

import java.math.BigDecimal;

/** Product hit returned by natural language semantic search. */
public record ProductSearchResult(
        String productId,
        String content,
        double score,
        String category,
        String categoryEn,
        BigDecimal referencePrice,
        int stock,
        boolean inStock) {
}
