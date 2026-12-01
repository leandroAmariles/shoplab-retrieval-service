package com.shoplab.retrieval.domain.model;

/** Product chunk paired with its computed embedding vector ready for persistence. */
public record EmbeddedProductChunk(ProductChunkData chunk, float[] vector) {
}
