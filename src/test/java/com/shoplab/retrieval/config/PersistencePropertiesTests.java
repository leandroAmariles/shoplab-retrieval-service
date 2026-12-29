package com.shoplab.retrieval.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class PersistencePropertiesTests {

    @ParameterizedTest
    @ValueSource(strings = {"jdbc", "JDBC", " Jdbc "})
    void acceptsJdbcInAnyCase(String mode) {
        assertThat(new PersistenceProperties(mode).mode()).isEqualTo(PersistenceProperties.JDBC);
    }

    @Test
    void acceptsR2dbcInAnyCase() {
        assertThat(new PersistenceProperties("R2DBC").mode()).isEqualTo(PersistenceProperties.R2DBC);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "jpa", "r2dbc,jdbc"})
    void rejectsAnyOtherValueNamingTheProperty(String mode) {
        assertThatThrownBy(() -> new PersistenceProperties(mode)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shoplab.persistence.mode");
    }
}
