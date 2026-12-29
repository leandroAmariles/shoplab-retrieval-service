package com.shoplab.retrieval.infrastructure.out.embedding.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/** Body of an error answer of the gateway. */
@JsonIgnoreProperties(ignoreUnknown = true)
public record OpenAiErrorEnvelope(OpenAiErrorDetail error) {
}
