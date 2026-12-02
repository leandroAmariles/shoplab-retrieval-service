package com.shoplab.retrieval.shared.exception;

import org.springframework.http.HttpStatus;

/**
 * Error codes of this service. They keep the {@code SLHD} prefix they had in the monolith: consumers already
 * depend on them (specs/LAB-129).
 */
public enum ResponseCodeEnum {

    DOCUMENT_UNSUPPORTED_FORMAT("SLHD_RETR_00001", HttpStatus.UNSUPPORTED_MEDIA_TYPE,
            "The document format is not supported: only PDF and Markdown are accepted"),
    DOCUMENT_TOO_LARGE("SLHD_RETR_00002", HttpStatus.CONTENT_TOO_LARGE, "The document is too large"),
    DOCUMENT_INVALID("SLHD_RETR_00003", HttpStatus.UNPROCESSABLE_CONTENT,
            "The document is empty, has no extractable text, is corrupt or cannot be chunked"),
    INGEST_SERVICE_UNAVAILABLE("SLHD_RETR_00004", HttpStatus.SERVICE_UNAVAILABLE,
            "The document parsing service is not available"),
    INGEST_SERVICE_FAILED("SLHD_RETR_00005", HttpStatus.BAD_GATEWAY,
            "The document parsing service failed"),
    EMBEDDING_SERVICE_UNAVAILABLE("SLHD_RETR_00006", HttpStatus.SERVICE_UNAVAILABLE,
            "The embedding model is not available"),
    EMBEDDING_SERVICE_FAILED("SLHD_RETR_00007", HttpStatus.BAD_GATEWAY, "The embedding model failed"),
    EMBEDDING_DIMENSION_MISMATCH("SLHD_RETR_00008", HttpStatus.BAD_GATEWAY,
            "The embedding model returned a vector of an unexpected size"),
    SEARCH_QUERY_INVALID("SLHD_RETR_00009", HttpStatus.UNPROCESSABLE_CONTENT,
            "The search query must not be blank"),
    EMBEDDING_BUDGET_EXCEEDED("SLHD_RETR_00010", HttpStatus.TOO_MANY_REQUESTS,
            "The model usage budget is exhausted, try again later"),
    CATALOG_SERVICE_FAILED("SLHD_RETR_00011", HttpStatus.BAD_GATEWAY, "The catalog service failed"),
    CATALOG_SYNC_ALREADY_RUNNING("SLHD_RETR_00012", HttpStatus.CONFLICT,
            "A catalog synchronization is already in progress"),
    CATALOG_SYNC_INVALID_PARAMETER("SLHD_RETR_00013", HttpStatus.UNPROCESSABLE_CONTENT,
            "The catalog synchronization parameters are invalid"),
    INVALID_METADATA_FILTER("SLHD_RETR_00014", HttpStatus.UNPROCESSABLE_CONTENT,
            "The metadata filter parameters are invalid"),
    INVALID_SEARCH_MODE("SLHD_RETR_00015", HttpStatus.UNPROCESSABLE_CONTENT,
            "The search mode is not supported: use VECTOR or HYBRID"),
    DATABASE_UNAVAILABLE("SLHD_DBAS_00001", HttpStatus.SERVICE_UNAVAILABLE, "The database is not available"),
    DATABASE_MIGRATION_FAILED("SLHD_DBAS_00002", HttpStatus.INTERNAL_SERVER_ERROR,
            "A module schema migration failed"),
    UNEXPECTED_ERROR("SLHD_GENE_00001", HttpStatus.INTERNAL_SERVER_ERROR, "Unexpected error"),
    INVALID_REQUEST_BODY("SLHD_GENE_00002", HttpStatus.BAD_REQUEST, "The request body could not be read");

    private final String code;
    private final HttpStatus httpStatus;
    private final String defaultMessage;

    ResponseCodeEnum(String code, HttpStatus httpStatus, String defaultMessage) {
        this.code = code;
        this.httpStatus = httpStatus;
        this.defaultMessage = defaultMessage;
    }

    public String getCode() {
        return code;
    }

    public HttpStatus getHttpStatus() {
        return httpStatus;
    }

    public String getDefaultMessage() {
        return defaultMessage;
    }
}
