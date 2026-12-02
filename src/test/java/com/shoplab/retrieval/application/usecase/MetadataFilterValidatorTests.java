package com.shoplab.retrieval.application.usecase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.config.RetrievalFilterProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.shared.exception.BusinessException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class MetadataFilterValidatorTests {

    private final EmbeddingMetricsPort metrics = mock(EmbeddingMetricsPort.class);
    private final MetadataFilterValidator validator = new MetadataFilterValidator(
            RetrievalFilterProperties.defaults(), metrics);

    @Test
    void parsesValidKnowledgeFiltersWithCsvTopicsAndCaseInsensitivity() {
        MetadataFilterCriteria criteria = validator.parseAndValidate(
                "knowledge", List.of("shipping,returns", "returns"), "POLICY",
                null, null, null, null, ChunkSourceType.KNOWLEDGE, false);

        assertThat(criteria.sourceType()).isEqualTo(ChunkSourceType.KNOWLEDGE);
        assertThat(criteria.topics()).containsExactly("shipping", "returns");
        assertThat(criteria.documentType()).isEqualTo("policy");
        assertThat(criteria.hasSecondaryFilters()).isTrue();
    }

    @Test
    void parsesValidProductFilters() {
        MetadataFilterCriteria criteria = validator.parseAndValidate(
                "PRODUCT", null, null, "fashion_shoes", "50.00", "200.50", "true",
                ChunkSourceType.KNOWLEDGE, false);

        assertThat(criteria.sourceType()).isEqualTo(ChunkSourceType.PRODUCT);
        assertThat(criteria.category()).isEqualTo("fashion_shoes");
        assertThat(criteria.minPrice()).isEqualByComparingTo(new BigDecimal("50.00"));
        assertThat(criteria.maxPrice()).isEqualByComparingTo(new BigDecimal("200.50"));
        assertThat(criteria.inStock()).isTrue();
    }

    @Test
    void rejectsUnknownSourceType() {
        assertThatThrownBy(() -> validator.parseAndValidate(
                "ORDERS", null, null, null, null, null, null, ChunkSourceType.KNOWLEDGE, false))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getResponseCode())
                .isEqualTo(ResponseCodeEnum.INVALID_METADATA_FILTER);

        verify(metrics).recordFilterValidationError("invalid_source");
    }

    @Test
    void rejectsUnknownTopic() {
        assertThatThrownBy(() -> validator.parseAndValidate(
                "KNOWLEDGE", List.of("unknown_topic"), null, null, null, null, null,
                ChunkSourceType.KNOWLEDGE, false))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getResponseCode())
                .isEqualTo(ResponseCodeEnum.INVALID_METADATA_FILTER);

        verify(metrics).recordFilterValidationError("invalid_topic");
    }

    @Test
    void rejectsUnknownDocumentType() {
        assertThatThrownBy(() -> validator.parseAndValidate(
                "KNOWLEDGE", null, "manual", null, null, null, null, ChunkSourceType.KNOWLEDGE, false))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getResponseCode())
                .isEqualTo(ResponseCodeEnum.INVALID_METADATA_FILTER);

        verify(metrics).recordFilterValidationError("invalid_doc_type");
    }

    @ParameterizedTest
    @ValueSource(strings = {"   ", "category; DROP TABLE chunk;", "a/b"})
    void rejectsInvalidCategoryCharactersOrBlank(String rawCategory) {
        assertThatThrownBy(() -> validator.parseAndValidate(
                "PRODUCT", null, null, rawCategory, null, null, null, ChunkSourceType.PRODUCT, true))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getResponseCode())
                .isEqualTo(ResponseCodeEnum.INVALID_METADATA_FILTER);

        verify(metrics).recordFilterValidationError("invalid_category");
    }

    @Test
    void rejectsNegativeOrInvertedPriceRange() {
        assertThatThrownBy(() -> validator.parseAndValidate(
                "PRODUCT", null, null, null, "-1", null, null, ChunkSourceType.PRODUCT, true))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getResponseCode())
                .isEqualTo(ResponseCodeEnum.INVALID_METADATA_FILTER);

        assertThatThrownBy(() -> validator.parseAndValidate(
                "PRODUCT", null, null, null, "300", "100", null, ChunkSourceType.PRODUCT, true))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getResponseCode())
                .isEqualTo(ResponseCodeEnum.INVALID_METADATA_FILTER);
    }

    @Test
    void rejectsIncompatibleCrossSourceFilters() {
        assertThatThrownBy(() -> validator.parseAndValidate(
                "PRODUCT", List.of("returns"), null, null, null, null, null,
                ChunkSourceType.KNOWLEDGE, false))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getResponseCode())
                .isEqualTo(ResponseCodeEnum.INVALID_METADATA_FILTER);

        assertThatThrownBy(() -> validator.parseAndValidate(
                "KNOWLEDGE", null, null, null, null, "100", null,
                ChunkSourceType.KNOWLEDGE, false))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getResponseCode())
                .isEqualTo(ResponseCodeEnum.INVALID_METADATA_FILTER);
    }
}
