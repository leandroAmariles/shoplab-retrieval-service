package com.shoplab.retrieval.config;

import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings for reading catalog-service over HTTP, indexing product chunks, and searching them under
 * {@code shoplab.retrieval.catalog}.
 */
@ConfigurationProperties("shoplab.retrieval.catalog")
public record CatalogProperties(
        String baseUrl,
        Duration timeout,
        Integer pageSize,
        Integer embeddingBatchSize,
        Duration lockTtl,
        Integer searchDefaultLimit,
        Integer maxRetries) {

    private static final String DEFAULT_BASE_URL = "http://localhost:8085";
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);
    private static final int DEFAULT_PAGE_SIZE = 200;
    private static final int MAX_PAGE_SIZE = 200;
    private static final int DEFAULT_EMBEDDING_BATCH_SIZE = 64;
    private static final int MAX_EMBEDDING_BATCH_SIZE = 256;
    private static final Duration DEFAULT_LOCK_TTL = Duration.ofSeconds(90);
    private static final Duration MIN_LOCK_TTL = Duration.ofSeconds(30);
    private static final int DEFAULT_SEARCH_LIMIT = 5;
    private static final int DEFAULT_MAX_RETRIES = 2;
    private static final int MAX_ALLOWED_RETRIES = 5;

    public CatalogProperties {
        baseUrl = baseUrl == null || baseUrl.isBlank() ? DEFAULT_BASE_URL : baseUrl.trim();
        timeout = timeout == null ? DEFAULT_TIMEOUT : timeout;
        pageSize = pageSize == null ? DEFAULT_PAGE_SIZE : pageSize;
        embeddingBatchSize = embeddingBatchSize == null ? DEFAULT_EMBEDDING_BATCH_SIZE : embeddingBatchSize;
        lockTtl = lockTtl == null ? DEFAULT_LOCK_TTL : lockTtl;
        searchDefaultLimit = searchDefaultLimit == null ? DEFAULT_SEARCH_LIMIT : searchDefaultLimit;
        maxRetries = maxRetries == null ? DEFAULT_MAX_RETRIES : maxRetries;

        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("shoplab.retrieval.catalog.timeout must be positive");
        }
        if (pageSize < 1 || pageSize > MAX_PAGE_SIZE) {
            throw new IllegalArgumentException("shoplab.retrieval.catalog.page-size must be between 1 and "
                    + MAX_PAGE_SIZE + " but was " + pageSize);
        }
        if (embeddingBatchSize < 1 || embeddingBatchSize > MAX_EMBEDDING_BATCH_SIZE) {
            throw new IllegalArgumentException(
                    "shoplab.retrieval.catalog.embedding-batch-size must be between 1 and "
                            + MAX_EMBEDDING_BATCH_SIZE + " but was " + embeddingBatchSize);
        }
        if (lockTtl.compareTo(MIN_LOCK_TTL) < 0) {
            throw new IllegalArgumentException("shoplab.retrieval.catalog.lock-ttl must be at least 30s");
        }
        if (searchDefaultLimit < 1 || searchDefaultLimit > RetrievalConstants.MAX_SEARCH_LIMIT) {
            throw new IllegalArgumentException(
                    "shoplab.retrieval.catalog.search-default-limit must be between 1 and "
                            + RetrievalConstants.MAX_SEARCH_LIMIT + " but was " + searchDefaultLimit);
        }
        if (maxRetries < 0 || maxRetries > MAX_ALLOWED_RETRIES) {
            throw new IllegalArgumentException("shoplab.retrieval.catalog.max-retries must be between 0 and "
                    + MAX_ALLOWED_RETRIES + " but was " + maxRetries);
        }
    }
}
