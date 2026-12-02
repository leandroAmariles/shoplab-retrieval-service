package com.shoplab.retrieval.domain.model.enums;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SearchModeTests {

    @Test
    void anOmittedParameterIsTheVectorSearch() {
        assertThat(SearchMode.fromExternalValue(null)).isEqualTo(SearchMode.VECTOR);
    }

    @Test
    void theTwoModesAreRecognizedByTheirExactName() {
        assertThat(SearchMode.fromExternalValue("VECTOR")).isEqualTo(SearchMode.VECTOR);
        assertThat(SearchMode.fromExternalValue("HYBRID")).isEqualTo(SearchMode.HYBRID);
    }

    @ParameterizedTest
    @ValueSource(strings = {"hybrid", "Hybrid", "", " ", "FUZZY", "HYBRID ", "VECTOR,HYBRID"})
    void anythingElseIsNotAMode(String value) {
        assertThat(SearchMode.fromExternalValue(value)).isNull();
    }

    @Test
    void theDegradationReasonsSeparateTheEmbeddingFailuresFromTheLexicalOnes() {
        assertThat(DegradationReason.EMBEDDING_TIMEOUT.isEmbeddingFailure()).isTrue();
        assertThat(DegradationReason.EMBEDDING_FAILURE.isEmbeddingFailure()).isTrue();
        assertThat(DegradationReason.EMBEDDING_BUDGET.isEmbeddingFailure()).isTrue();
        assertThat(DegradationReason.LEXICAL_TIMEOUT.isEmbeddingFailure()).isFalse();
        assertThat(DegradationReason.LEXICAL_FAILURE.isEmbeddingFailure()).isFalse();
        assertThat(DegradationReason.LEXICAL_FAILURE.tagValue()).isEqualTo("lexical_failure");
    }
}
