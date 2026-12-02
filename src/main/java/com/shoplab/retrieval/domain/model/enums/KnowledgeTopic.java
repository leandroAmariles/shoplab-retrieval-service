package com.shoplab.retrieval.domain.model.enums;

import java.util.Locale;

/** Allowlisted knowledge base topics for metadata filtering (specs/LAB-36). */
public enum KnowledgeTopic {
    SHIPPING("shipping"),
    RETURNS("returns"),
    WARRANTY("warranty"),
    PAYMENTS("payments"),
    PRIVACY("privacy");

    private final String externalValue;

    KnowledgeTopic(String externalValue) {
        this.externalValue = externalValue;
    }

    public String getExternalValue() {
        return externalValue;
    }

    public static KnowledgeTopic fromExternalValue(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        for (KnowledgeTopic topic : values()) {
            if (topic.externalValue.equals(normalized)) {
                return topic;
            }
        }
        return null;
    }
}
