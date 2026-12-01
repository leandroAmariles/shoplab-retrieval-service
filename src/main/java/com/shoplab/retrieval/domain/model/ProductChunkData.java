package com.shoplab.retrieval.domain.model;

/** Prepared product chunk ready for embedding calculation and persistence in retrieval.chunk. */
public record ProductChunkData(
        String productId,
        String content,
        String metadataJson,
        String contentHash) {
}
