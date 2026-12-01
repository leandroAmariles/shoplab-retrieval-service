package com.shoplab.retrieval.domain.model;

import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import java.math.BigDecimal;
import java.util.List;

/**
 * Validated metadata filter criteria applied directly inside the vector store search (specs/LAB-36).
 */
public record MetadataFilterCriteria(
        ChunkSourceType sourceType,
        List<String> topics,
        String documentType,
        String category,
        BigDecimal minPrice,
        BigDecimal maxPrice,
        Boolean inStock) {

    public MetadataFilterCriteria {
        sourceType = sourceType == null ? ChunkSourceType.KNOWLEDGE : sourceType;
        topics = topics == null ? List.of() : List.copyOf(topics);
    }

    public static MetadataFilterCriteria defaultKnowledge() {
        return new MetadataFilterCriteria(ChunkSourceType.KNOWLEDGE, List.of(), null, null, null, null, null);
    }

    public static MetadataFilterCriteria defaultProduct() {
        return new MetadataFilterCriteria(ChunkSourceType.PRODUCT, List.of(), null, null, null, null, null);
    }

    public boolean hasSecondaryFilters() {
        return !topics.isEmpty()
                || documentType != null
                || category != null
                || minPrice != null
                || maxPrice != null
                || inStock != null;
    }
}
