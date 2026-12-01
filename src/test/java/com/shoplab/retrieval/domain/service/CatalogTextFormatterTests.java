package com.shoplab.retrieval.domain.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.shoplab.retrieval.domain.model.CatalogProductSnapshot;
import com.shoplab.retrieval.domain.model.ProductChunkData;
import com.shoplab.retrieval.domain.model.ProductDimensions;
import java.io.InputStream;
import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.yaml.snakeyaml.Yaml;

class CatalogTextFormatterTests {

    private Map<String, String> descriptions;
    private CatalogTextFormatter formatter;

    @BeforeEach
    void setup() throws Exception {
        Map<String, String> loaded = new LinkedHashMap<>();
        try (InputStream stream = new ClassPathResource("catalog-category-descriptions.yml").getInputStream()) {
            Map<?, ?> raw = new Yaml().load(stream);
            raw.forEach((k, v) -> loaded.put(k.toString(), v.toString()));
        }
        descriptions = Map.copyOf(loaded);
        formatter = new CatalogTextFormatter(descriptions);
    }

    @Test
    void dictionaryContainsAll73OlistCategories() {
        assertThat(descriptions).hasSize(73);
        assertThat(descriptions).containsKeys("fashion_calcados", "pc_gamer",
                "portateis_cozinha_e_preparadores_de_alimentos");
    }

    @Test
    void formatsShoesWithSpanishEnrichmentAndExcludesProductIdFromText() {
        CatalogProductSnapshot product = new CatalogProductSnapshot(
                "1e9e8ef04dbcff4541ed26657ea517e5",
                "fashion_calcados",
                "fashion_shoes",
                new BigDecimal("129.9"),
                42,
                650,
                new ProductDimensions(32, 12, 22));

        ProductChunkData formatted = formatter.format(product);

        assertThat(formatted.content())
                .contains("Calzado y moda")
                .contains("zapatillas")
                .contains("lluvia")
                .contains("fashion shoes")
                .contains("fashion calcados")
                .contains("129.90 BRL")
                .contains("en stock (42 unidades)")
                .contains("650 g")
                .contains("32x12x22 cm")
                .doesNotContain("1e9e8ef04dbcff4541ed26657ea517e5");

        assertThat(formatted.metadataJson())
                .contains("\"source_type\":\"product\"")
                .contains("\"product_id\":\"1e9e8ef04dbcff4541ed26657ea517e5\"")
                .contains("\"category\":\"fashion_calcados\"")
                .contains("\"category_en\":\"fashion_shoes\"")
                .contains("\"reference_price\":129.90")
                .contains("\"stock\":42")
                .contains("\"in_stock\":true");
    }

    @Test
    void handlesNullCategoryPriceAndOutOfStockWithoutErrors() {
        CatalogProductSnapshot product = new CatalogProductSnapshot(
                "abc123",
                null,
                null,
                null,
                0,
                null,
                null);

        ProductChunkData formatted = formatter.format(product);

        assertThat(formatted.content())
                .contains("Sin categoría especificada")
                .contains("agotado (0 unidades)")
                .doesNotContain("Precio de referencia")
                .doesNotContain("Especificaciones físicas");
        assertThat(formatted.metadataJson())
                .contains("\"source_type\":\"product\"")
                .contains("\"product_id\":\"abc123\"")
                .contains("\"stock\":0")
                .contains("\"in_stock\":false")
                .doesNotContain("reference_price")
                .doesNotContain("\"category\"");
    }

    @Test
    void fallsBackToNormalizedUnknownCategory() {
        CatalogProductSnapshot product = new CatalogProductSnapshot(
                "xyz999",
                "nova_categoria_pt",
                "new_category_en",
                new BigDecimal("10.00"),
                5,
                null,
                null);

        ProductChunkData formatted = formatter.format(product);

        assertThat(formatted.content()).contains("new category en | nova categoria pt");
    }

    @Test
    void producesDeterministicSha256ContentHash() {
        CatalogProductSnapshot product = new CatalogProductSnapshot(
                "same-id", "perfumaria", "perfumery", new BigDecimal("59.90"), 10, 200, null);

        ProductChunkData first = formatter.format(product);
        ProductChunkData second = formatter.format(product);

        assertThat(first.contentHash()).hasSize(64).isEqualTo(second.contentHash());
    }

    @Test
    void rejectsBlankProductId() {
        CatalogProductSnapshot invalid = new CatalogProductSnapshot(" ", "perfumaria", "perfumery",
                BigDecimal.ONE, 1, null, null);
        assertThatThrownBy(() -> formatter.format(invalid)).isInstanceOf(IllegalArgumentException.class);
    }
}
