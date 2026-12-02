package com.shoplab.retrieval.domain.model.enums;

import java.util.Locale;

/** Why a hybrid search answered with a single branch; also the bounded value of the degradation metric tag. */
public enum DegradationReason {

    EMBEDDING_TIMEOUT,
    EMBEDDING_FAILURE,
    EMBEDDING_BUDGET,
    LEXICAL_TIMEOUT,
    LEXICAL_FAILURE;

    public String tagValue() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** The embedding model is the branch that failed: there is no query vector, so no cosine similarity. */
    public boolean isEmbeddingFailure() {
        return this == EMBEDDING_TIMEOUT || this == EMBEDDING_FAILURE || this == EMBEDDING_BUDGET;
    }
}
