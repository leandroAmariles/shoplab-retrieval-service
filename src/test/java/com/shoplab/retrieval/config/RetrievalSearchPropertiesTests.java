package com.shoplab.retrieval.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RetrievalSearchPropertiesTests {

    @Test
    void defaultsToTheDefaultOfPgvector() {
        assertThat(new RetrievalSearchProperties(null).hnswEfSearch()).isEqualTo(40);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 64, 1000})
    void acceptsValuesInRange(int value) {
        assertThat(new RetrievalSearchProperties(value).hnswEfSearch()).isEqualTo(value);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, 1001})
    void rejectsValuesOutOfRangeNamingTheProperty(int value) {
        assertThatThrownBy(() -> new RetrievalSearchProperties(value)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shoplab.retrieval.search.hnsw-ef-search");
    }
}
