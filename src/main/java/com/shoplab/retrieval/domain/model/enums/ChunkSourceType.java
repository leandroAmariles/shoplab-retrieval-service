package com.shoplab.retrieval.domain.model.enums;

/** Discriminator separating knowledge base documents from catalog products inside retrieval.chunk. */
public enum ChunkSourceType {

    KNOWLEDGE("KNOWLEDGE", "knowledge"),
    PRODUCT("PRODUCT", "product");

    private final String dbValue;
    private final String metadataValue;

    ChunkSourceType(String dbValue, String metadataValue) {
        this.dbValue = dbValue;
        this.metadataValue = metadataValue;
    }

    public String getDbValue() {
        return dbValue;
    }

    public String getMetadataValue() {
        return metadataValue;
    }
}
