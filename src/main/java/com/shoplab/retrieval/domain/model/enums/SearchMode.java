package com.shoplab.retrieval.domain.model.enums;

/** How a search retrieves chunks: by vector similarity only (default) or fusing it with full-text search. */
public enum SearchMode {

    VECTOR,
    HYBRID;

    /**
     * The mode named by the {@code searchMode} parameter: an omitted parameter is {@link #VECTOR}; the match is exact
     * and case-sensitive, and {@code null} is returned when the value is not one of the two modes (the caller turns
     * that into the {@code INVALID_SEARCH_MODE} error).
     */
    public static SearchMode fromExternalValue(String value) {
        if (value == null) {
            return VECTOR;
        }
        for (SearchMode mode : values()) {
            if (mode.name().equals(value)) {
                return mode;
            }
        }
        return null;
    }
}
