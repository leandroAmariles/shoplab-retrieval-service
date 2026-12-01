package com.shoplab.retrieval.domain.model.enums;

/** Lifecycle state of a catalog synchronization run. */
public enum CatalogSyncState {

    IDLE,
    RUNNING,
    COMPLETED,
    FAILED;

    public static CatalogSyncState fromExternalValue(String value) {
        if (value == null || value.isBlank()) {
            return IDLE;
        }
        return CatalogSyncState.valueOf(value.trim().toUpperCase(java.util.Locale.ROOT));
    }
}
