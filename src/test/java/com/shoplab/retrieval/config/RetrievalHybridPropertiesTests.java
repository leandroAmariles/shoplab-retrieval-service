package com.shoplab.retrieval.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.shoplab.retrieval.domain.model.RankFusionSettings;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RetrievalHybridPropertiesTests {

    @Test
    void usesTheDocumentedDefaultsWhenNothingIsConfigured() {
        RetrievalHybridProperties properties = RetrievalHybridProperties.defaults();

        assertThat(properties.rrfK()).isEqualTo(60);
        assertThat(properties.candidateMultiplier()).isEqualTo(4);
        assertThat(properties.minCandidates()).isEqualTo(20);
        assertThat(properties.maxCandidates()).isEqualTo(200);
        assertThat(properties.branchTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(properties.maxQueryChars()).isEqualTo(512);
        assertThat(properties.catalogIgnoredTerms()).contains("stock", "precio", "producto");
    }

    @ParameterizedTest
    @CsvSource({"0", "1001", "-1"})
    void anRrfKOutOfRangeIsRejectedNamingTheProperty(int k) {
        assertThatThrownBy(() -> new RetrievalHybridProperties(k, null, null, null, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shoplab.retrieval.hybrid.rrf-k must be between 1 and 1000");
    }

    @ParameterizedTest
    @CsvSource({"0", "11"})
    void aCandidateMultiplierOutOfRangeIsRejected(int multiplier) {
        assertThatThrownBy(() -> new RetrievalHybridProperties(null, multiplier, null, null, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("candidate-multiplier must be between 1 and 10");
    }

    @ParameterizedTest
    @CsvSource({"0", "201"})
    void minCandidatesOutOfRangeIsRejected(int min) {
        assertThatThrownBy(() -> new RetrievalHybridProperties(null, null, min, null, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("min-candidates must be between 1 and 200");
    }

    @Test
    void maxCandidatesBelowTheLargestLimitIsRejected() {
        assertThatThrownBy(() -> new RetrievalHybridProperties(null, null, null, 49, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max-candidates must be at least 50");
    }

    @Test
    void maxCandidatesBelowMinCandidatesIsRejected() {
        assertThatThrownBy(() -> new RetrievalHybridProperties(null, null, 150, 100, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max-candidates must be at least 50 and at least min-candidates (150)");
    }

    @Test
    void aBranchTimeoutThatIsNotPositiveIsRejected() {
        assertThatThrownBy(() -> new RetrievalHybridProperties(null, null, null, null, Duration.ZERO, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("branch-timeout must be above zero");
    }

    @ParameterizedTest
    @CsvSource({"15", "4001"})
    void maxQueryCharsOutOfRangeIsRejected(int chars) {
        assertThatThrownBy(() -> new RetrievalHybridProperties(null, null, null, null, null, chars, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max-query-chars must be between 16 and 4000");
    }

    @Test
    void theSettingsCarryTheValuesAndNormalizeTheIgnoredTerms() {
        RetrievalHybridProperties properties = new RetrievalHybridProperties(30, 3, 10, 120,
                Duration.ofSeconds(2), 256, List.of("Catálogo", "PRECIO"));

        RankFusionSettings settings = properties.settings();

        assertThat(settings.rrfK()).isEqualTo(30);
        assertThat(settings.branchTimeout()).isEqualTo(Duration.ofSeconds(2));
        assertThat(settings.catalogIgnoredTerms()).containsExactly("catalogo", "precio");
    }
}
