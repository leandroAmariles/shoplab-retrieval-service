package com.shoplab.retrieval.config;

import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Configuration properties for metadata filter allowlists and limits (specs/LAB-36).
 */
@Validated
@ConfigurationProperties("shoplab.retrieval.filters")
public record RetrievalFilterProperties(
        @Min(1) @Max(200) Integer maxCategoryLength,
        @NotEmpty List<String> allowedTopics,
        @NotEmpty List<String> allowedDocumentTypes) {

    public RetrievalFilterProperties {
        maxCategoryLength = maxCategoryLength == null
                ? RetrievalConstants.DEFAULT_MAX_CATEGORY_LENGTH : maxCategoryLength;
        allowedTopics = allowedTopics == null || allowedTopics.isEmpty()
                ? List.of("shipping", "returns", "warranty", "payments", "privacy")
                : List.copyOf(allowedTopics);
        allowedDocumentTypes = allowedDocumentTypes == null || allowedDocumentTypes.isEmpty()
                ? List.of("policy", "faq")
                : List.copyOf(allowedDocumentTypes);
    }

    public static RetrievalFilterProperties defaults() {
        return new RetrievalFilterProperties(
                RetrievalConstants.DEFAULT_MAX_CATEGORY_LENGTH,
                List.of("shipping", "returns", "warranty", "payments", "privacy"),
                List.of("policy", "faq"));
    }
}
