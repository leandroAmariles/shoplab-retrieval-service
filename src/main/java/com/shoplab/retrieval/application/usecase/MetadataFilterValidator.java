package com.shoplab.retrieval.application.usecase;

import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.config.RetrievalFilterProperties;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import com.shoplab.retrieval.domain.model.enums.SearchMode;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Validates and normalizes metadata filter parameters against strict allowlists before embedding or SQL execution
 * (specs/LAB-36).
 */
@Component
public class MetadataFilterValidator {

    private static final Pattern CATEGORY_PATTERN = Pattern.compile("^[a-zA-Z0-9_\\- ]+$");

    private final RetrievalFilterProperties properties;
    private final EmbeddingMetricsPort metrics;

    @Autowired
    public MetadataFilterValidator(RetrievalFilterProperties properties, EmbeddingMetricsPort metrics) {
        this.properties = properties;
        this.metrics = metrics;
    }

    public MetadataFilterValidator() {
        this(RetrievalFilterProperties.defaults(), null);
    }

    public MetadataFilterCriteria parseAndValidate(String rawSourceType, List<String> rawTopics,
            String rawDocumentType, String rawCategory, String rawMinPrice, String rawMaxPrice, String rawInStock,
            ChunkSourceType defaultSourceType, boolean enforceFixedSourceType) {
        ChunkSourceType sourceType = parseSourceType(rawSourceType, defaultSourceType, enforceFixedSourceType);
        List<String> topics = parseTopics(rawTopics);
        String documentType = parseDocumentType(rawDocumentType);
        String category = parseCategory(rawCategory);
        BigDecimal minPrice = parsePrice(rawMinPrice);
        BigDecimal maxPrice = parsePrice(rawMaxPrice);
        Boolean inStock = parseBoolean(rawInStock);

        if (minPrice != null && maxPrice != null && minPrice.compareTo(maxPrice) > 0) {
            throw invalid("invalid_price_range");
        }
        if (sourceType == ChunkSourceType.KNOWLEDGE
                && (category != null || minPrice != null || maxPrice != null || inStock != null)) {
            throw invalid("incompatible_filter");
        }
        if (sourceType == ChunkSourceType.PRODUCT && (!topics.isEmpty() || documentType != null)) {
            throw invalid("incompatible_filter");
        }
        return new MetadataFilterCriteria(sourceType, topics, documentType, category, minPrice, maxPrice, inStock);
    }

    public void validateCriteria(MetadataFilterCriteria criteria) {
        if (criteria == null) {
            return;
        }
        parseAndValidate(
                criteria.sourceType().name(),
                criteria.topics(),
                criteria.documentType(),
                criteria.category(),
                criteria.minPrice() == null ? null : criteria.minPrice().toPlainString(),
                criteria.maxPrice() == null ? null : criteria.maxPrice().toPlainString(),
                criteria.inStock() == null ? null : criteria.inStock().toString(),
                criteria.sourceType(),
                false);
    }

    private ChunkSourceType parseSourceType(String rawSourceType, ChunkSourceType defaultSourceType,
            boolean enforceFixedSourceType) {
        if (rawSourceType == null || rawSourceType.isBlank()) {
            return defaultSourceType;
        }
        String normalized = rawSourceType.trim().toUpperCase(Locale.ROOT);
        ChunkSourceType parsed;
        if (ChunkSourceType.KNOWLEDGE.name().equals(normalized)) {
            parsed = ChunkSourceType.KNOWLEDGE;
        } else if (ChunkSourceType.PRODUCT.name().equals(normalized)) {
            parsed = ChunkSourceType.PRODUCT;
        } else {
            throw invalid("invalid_source");
        }
        if (enforceFixedSourceType && parsed != defaultSourceType) {
            throw invalid("invalid_source");
        }
        return parsed;
    }

    private List<String> parseTopics(List<String> rawTopics) {
        if (rawTopics == null || rawTopics.isEmpty()) {
            return List.of();
        }
        Set<String> allowed = new LinkedHashSet<>();
        for (String topic : properties.allowedTopics()) {
            allowed.add(topic.toLowerCase(Locale.ROOT));
        }
        List<String> normalized = new ArrayList<>();
        for (String entry : rawTopics) {
            if (entry == null) {
                throw invalid("invalid_topic");
            }
            for (String token : entry.split(",")) {
                String candidate = token.trim().toLowerCase(Locale.ROOT);
                if (candidate.isEmpty() || !allowed.contains(candidate)) {
                    throw invalid("invalid_topic");
                }
                if (!normalized.contains(candidate)) {
                    normalized.add(candidate);
                }
            }
        }
        return List.copyOf(normalized);
    }

    private String parseDocumentType(String rawDocumentType) {
        if (rawDocumentType == null) {
            return null;
        }
        String candidate = rawDocumentType.trim().toLowerCase(Locale.ROOT);
        if (candidate.isEmpty()) {
            throw invalid("invalid_doc_type");
        }
        boolean allowed = properties.allowedDocumentTypes().stream()
                .anyMatch(type -> type.equalsIgnoreCase(candidate));
        if (!allowed) {
            throw invalid("invalid_doc_type");
        }
        return candidate;
    }

    private String parseCategory(String rawCategory) {
        if (rawCategory == null) {
            return null;
        }
        String trimmed = rawCategory.trim();
        if (trimmed.isEmpty() || trimmed.length() > properties.maxCategoryLength()
                || !CATEGORY_PATTERN.matcher(trimmed).matches()) {
            throw invalid("invalid_category");
        }
        return trimmed.toLowerCase(Locale.ROOT);
    }

    private BigDecimal parsePrice(String rawPrice) {
        if (rawPrice == null) {
            return null;
        }
        String trimmed = rawPrice.trim();
        if (trimmed.isEmpty()) {
            throw invalid("invalid_price_range");
        }
        BigDecimal value;
        try {
            value = new BigDecimal(trimmed);
        } catch (NumberFormatException ex) {
            throw invalid("invalid_price_range");
        }
        if (value.compareTo(BigDecimal.ZERO) < 0) {
            throw invalid("invalid_price_range");
        }
        return value;
    }

    private Boolean parseBoolean(String rawBoolean) {
        if (rawBoolean == null) {
            return null;
        }
        String normalized = rawBoolean.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(normalized)) {
            return Boolean.TRUE;
        }
        if ("false".equals(normalized)) {
            return Boolean.FALSE;
        }
        throw invalid("incompatible_filter");
    }

    /**
     * The retrieval strategy requested: nothing means {@code VECTOR}; the match is exact, so anything else fails with
     * {@code INVALID_SEARCH_MODE} before the model or the database is touched (specs/LAB-35).
     */
    public SearchMode parseSearchMode(String rawSearchMode) {
        SearchMode mode = SearchMode.fromExternalValue(rawSearchMode);
        if (mode == null) {
            if (metrics != null) {
                metrics.recordFilterValidationError("invalid_search_mode");
            }
            throw ExceptionUtil.business(ResponseCodeEnum.INVALID_SEARCH_MODE);
        }
        return mode;
    }

    private RuntimeException invalid(String reason) {
        if (metrics != null) {
            metrics.recordFilterValidationError(reason);
        }
        return ExceptionUtil.business(ResponseCodeEnum.INVALID_METADATA_FILTER);
    }
}
