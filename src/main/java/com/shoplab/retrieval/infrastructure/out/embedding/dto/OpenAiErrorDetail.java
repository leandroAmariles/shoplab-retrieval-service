package com.shoplab.retrieval.infrastructure.out.embedding.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/** The error of the gateway. Its message is not mapped: it may quote the input. */
@JsonIgnoreProperties(ignoreUnknown = true)
public record OpenAiErrorDetail(String type, String code) {
}
