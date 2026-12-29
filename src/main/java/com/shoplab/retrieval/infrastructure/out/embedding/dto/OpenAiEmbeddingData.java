package com.shoplab.retrieval.infrastructure.out.embedding.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/** One vector of the answer, with the position of its text in the request. */
@JsonIgnoreProperties(ignoreUnknown = true)
public record OpenAiEmbeddingData(Integer index, float[] embedding) {
}
