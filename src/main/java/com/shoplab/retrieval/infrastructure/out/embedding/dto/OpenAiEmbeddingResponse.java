package com.shoplab.retrieval.infrastructure.out.embedding.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;

/** Answer of {@code POST /embeddings}. */
@JsonIgnoreProperties(ignoreUnknown = true)
public record OpenAiEmbeddingResponse(List<OpenAiEmbeddingData> data) {
}
