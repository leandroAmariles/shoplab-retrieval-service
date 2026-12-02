package com.shoplab.retrieval.domain.model.enums;

import java.util.Locale;

/** Allowlisted knowledge document types for metadata filtering (specs/LAB-36). */
public enum KnowledgeDocumentType {
    POLICY("policy"),
    FAQ("faq");

    private final String externalValue;

    KnowledgeDocumentType(String externalValue) {
        this.externalValue = externalValue;
    }

    public String getExternalValue() {
        return externalValue;
    }

    public static KnowledgeDocumentType fromExternalValue(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        for (KnowledgeDocumentType type : values()) {
            if (type.externalValue.equals(normalized)) {
                return type;
            }
        }
        return null;
    }
}
