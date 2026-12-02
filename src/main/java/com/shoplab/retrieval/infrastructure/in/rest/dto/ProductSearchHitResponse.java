package com.shoplab.retrieval.infrastructure.in.rest.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.math.BigDecimal;
import java.util.List;

/**
 * A product found by the search. {@code fusedScore} and {@code branches} exist only in the hybrid mode and are omitted
 * otherwise; the nullable catalog fields keep being published as {@code null}, as before LAB-35.
 */
public record ProductSearchHitResponse(
        String productId,
        String content,
        double score,
        String category,
        String categoryEn,
        BigDecimal referencePrice,
        int stock,
        boolean inStock,
        @JsonInclude(JsonInclude.Include.NON_NULL) Double fusedScore,
        @JsonInclude(JsonInclude.Include.NON_NULL) List<String> branches) {

    public ProductSearchHitResponse(String productId, String content, double score, String category,
            String categoryEn, BigDecimal referencePrice, int stock, boolean inStock) {
        this(productId, content, score, category, categoryEn, referencePrice, stock, inStock, null, null);
    }
}
