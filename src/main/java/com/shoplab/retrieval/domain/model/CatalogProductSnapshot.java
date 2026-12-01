package com.shoplab.retrieval.domain.model;

import java.math.BigDecimal;

/** Immutable product snapshot fetched from catalog-service HTTP API. */
public record CatalogProductSnapshot(
        String productId,
        String categoryName,
        String categoryNameEn,
        BigDecimal referencePrice,
        int stock,
        Integer weightG,
        ProductDimensions dimensions) {
}
