package com.shoplab.retrieval.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings of the vector search under {@code shoplab.retrieval.search} (specs/LAB-139).
 *
 * @param hnswEfSearch candidates the HNSW index explores, set with {@code SET LOCAL hnsw.ef_search} in the transaction
 *                     of each R2DBC vector search (from 1 to 1000, default 40, the default of pgvector)
 */
@ConfigurationProperties("shoplab.retrieval.search")
public record RetrievalSearchProperties(Integer hnswEfSearch) {

    private static final int DEFAULT_EF_SEARCH = 40;
    private static final int MAX_EF_SEARCH = 1000;

    public RetrievalSearchProperties {
        hnswEfSearch = hnswEfSearch == null ? DEFAULT_EF_SEARCH : hnswEfSearch;
        if (hnswEfSearch < 1 || hnswEfSearch > MAX_EF_SEARCH) {
            throw new IllegalArgumentException("shoplab.retrieval.search.hnsw-ef-search must be between 1 and "
                    + MAX_EF_SEARCH + " but was " + hnswEfSearch);
        }
    }
}
