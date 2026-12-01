package com.shoplab.retrieval.infrastructure.in.rest.dto;

import java.math.BigDecimal;

public record ProductSearchHitResponse(
        String productId,
        String content,
        double score,
        String category,
        String categoryEn,
        BigDecimal referencePrice,
        int stock,
        boolean inStock) {
}
