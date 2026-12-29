package com.shoplab.retrieval.infrastructure.out.embedding.dto;

import java.util.List;

/** Body of {@code POST /embeddings} of an OpenAI-compatible API. */
public record OpenAiEmbeddingRequest(String model, List<String> input, String user) {
}
