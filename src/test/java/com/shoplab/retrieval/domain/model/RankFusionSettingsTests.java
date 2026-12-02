package com.shoplab.retrieval.domain.model;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.service.LexicalNormalizer;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RankFusionSettingsTests {

    private static RankFusionSettings defaults() {
        return new RankFusionSettings(60, 4, 20, 200, Duration.ofSeconds(5), 512, List.of());
    }

    @ParameterizedTest
    @CsvSource({"1,20", "5,20", "6,24", "20,80", "50,200"})
    void asksEachBranchForLimitTimesTheMultiplierWithinTheBounds(int limit, int expected) {
        assertThat(defaults().candidatesFor(limit)).isEqualTo(expected);
    }

    @Test
    void neverAsksForFewerCandidatesThanTheLimit() {
        RankFusionSettings tight = new RankFusionSettings(60, 1, 1, 50, Duration.ofSeconds(5), 512, List.of());

        assertThat(tight.candidatesFor(50)).isEqualTo(50);
        assertThat(tight.candidatesFor(7)).isEqualTo(7);
    }

    @Test
    void capsTheCandidatesAtTheConfiguredMaximum() {
        RankFusionSettings capped = new RankFusionSettings(60, 10, 20, 100, Duration.ofSeconds(5), 512, List.of());

        assertThat(capped.candidatesFor(40)).isEqualTo(100);
    }

    @Test
    void foldsAccentsAndCaseOfTheIgnoredTerms() {
        RankFusionSettings settings = new RankFusionSettings(60, 4, 20, 200, Duration.ofSeconds(5), 512,
                List.of("Catálogo", "CATALOGO", "Categoría"));

        assertThat(settings.catalogIgnoredTerms()).containsExactly("catalogo", "categoria");
    }

    @Test
    void theNormalizerFoldsTheAccentsOfSpanishAndPortugueseAndLeavesTheRestAlone() {
        assertThat(LexicalNormalizer.normalize("DEVOLUCIÓN ¿Aceptan açúcar, pão y niño? 99.90"))
                .isEqualTo("devolucion ¿aceptan acucar, pao y nino? 99.90");
        assertThat(LexicalNormalizer.normalize(null)).isNull();
    }
}
