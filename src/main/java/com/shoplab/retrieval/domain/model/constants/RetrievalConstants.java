package com.shoplab.retrieval.domain.model.constants;

public final class RetrievalConstants {

    public static final String PARSE_METRIC = "retrieval.ingest.parse";
    public static final String OUTCOME_TAG = "outcome";
    public static final String EMBEDDING_BATCH_METRIC = "retrieval.embedding.batch";
    public static final String EMBEDDING_DOCUMENTS_METRIC = "retrieval.embedding.documents";
    public static final String SEARCH_METRIC = "retrieval.search";
    /** Whole upload of a document from the screen, by outcome (specs/LAB-25). */
    public static final String UPLOAD_METRIC = "retrieval.upload";
    /** Documents of the knowledge base by indexing state, as of the last time the list was read. */
    public static final String DOCUMENTS_METRIC = "retrieval.documents";
    public static final String STATUS_TAG = "status";

    /** Logical parent document source and lock name for catalog product indexing (specs/LAB-34). */
    public static final String CATALOG_DOCUMENT_SOURCE = "catalog:olist";
    public static final String CATALOG_LOCK_NAME = "catalog";
    public static final String CATALOG_SYNC_PRODUCTS_METRIC = "retrieval.catalog.sync.products";
    public static final String CATALOG_SYNC_DURATION_METRIC = "retrieval.catalog.sync.duration";
    public static final String CATALOG_SEARCH_DURATION_METRIC = "retrieval.catalog.search.duration";
    public static final String CATALOG_SEARCH_RESULTS_METRIC = "retrieval.catalog.search.results";
    public static final String CATALOG_SYNC_INTERRUPTED_CODE = "CATALOG_SYNC_INTERRUPTED";

    /** Filtered vector store search metrics and validation limits (specs/LAB-36). */
    public static final String FILTERED_SEARCH_METRIC = "retrieval.search.filtered";
    public static final String FILTER_VALIDATION_ERRORS_METRIC = "retrieval.search.filter.validation.errors";
    public static final String SOURCE_TYPE_TAG = "source_type";
    public static final String HAS_SECONDARY_FILTERS_TAG = "has_secondary_filters";
    public static final String REASON_TAG = "reason";
    public static final int DEFAULT_MAX_CATEGORY_LENGTH = 100;

    /** Hybrid (vector + full-text) search metrics and defaults (specs/LAB-35). */
    public static final String HYBRID_SEARCH_METRIC = "retrieval.search.hybrid";
    public static final String HYBRID_BRANCH_DURATION_METRIC = "retrieval.search.hybrid.branch.duration";
    public static final String HYBRID_CONTRIBUTION_METRIC = "retrieval.search.hybrid.contribution";
    public static final String HYBRID_DEGRADED_METRIC = "retrieval.search.hybrid.degraded";
    public static final String BRANCH_TAG = "branch";
    public static final String CONTRIBUTION_TAG = "contribution";
    public static final String HYBRID_OUTCOME_TAG = "outcome";
    public static final String HYBRID_OUTCOME_FUSED = "fused";
    public static final String HYBRID_OUTCOME_LEXICAL_ONLY = "degraded_lexical_only";
    public static final String HYBRID_OUTCOME_VECTOR_ONLY = "degraded_vector_only";
    public static final int DEFAULT_RRF_K = 60;
    public static final int DEFAULT_CANDIDATE_MULTIPLIER = 4;
    public static final int MIN_CANDIDATES = 20;
    public static final int MAX_CANDIDATES = 200;
    public static final int MAX_QUERY_CHARS = 512;

    /** Size of the vectors: the width of {@code retrieval.chunk.embedding} (specs/LAB-19). */
    public static final int EMBEDDING_DIMENSIONS = 1024;
    public static final int MAX_SEARCH_LIMIT = 50;

    private RetrievalConstants() {
    }
}
