package com.shoplab.retrieval.domain.model;

/** Command to trigger catalog indexing synchronization. */
public record CatalogSyncCommand(boolean force, Integer maxProducts) {
}
