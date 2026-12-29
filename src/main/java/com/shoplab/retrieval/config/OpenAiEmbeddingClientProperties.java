package com.shoplab.retrieval.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The model gateway under {@code spring.ai.openai}. The names are the ones Spring AI used, kept when the client became a
 * {@code WebClient} (specs/LAB-139) so no environment has to change.
 *
 * @param baseUrl   OpenAI-compatible API of the gateway, including its version segment
 * @param apiKey    virtual key of this service
 * @param timeout   longest a whole call may take
 * @param embedding the logical model the service asks for
 */
@ConfigurationProperties("spring.ai.openai")
public record OpenAiEmbeddingClientProperties(String baseUrl, String apiKey, Duration timeout, Embedding embedding) {

    private static final String DEFAULT_BASE_URL = "http://localhost:4000/v1";
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(60);
    private static final String DEFAULT_MODEL = "embeddings";

    public OpenAiEmbeddingClientProperties {
        baseUrl = baseUrl == null || baseUrl.isBlank() ? DEFAULT_BASE_URL : baseUrl;
        apiKey = apiKey == null ? "" : apiKey;
        timeout = timeout == null ? DEFAULT_TIMEOUT : timeout;
        embedding = embedding == null ? new Embedding(null) : embedding;
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("spring.ai.openai.timeout must be above zero but was " + timeout);
        }
    }

    public record Embedding(String model) {

        public Embedding {
            model = model == null || model.isBlank() ? DEFAULT_MODEL : model;
        }
    }

    @Override
    public String toString() {
        return "OpenAiEmbeddingClientProperties[baseUrl=" + baseUrl + ", timeout=" + timeout + ", embedding="
                + embedding + "]";
    }
}
