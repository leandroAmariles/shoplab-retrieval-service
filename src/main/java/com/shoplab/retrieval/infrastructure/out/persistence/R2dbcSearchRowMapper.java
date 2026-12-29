package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.domain.model.ProductSearchResult;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import io.r2dbc.spi.Readable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Locale;
import java.util.UUID;

/** Turns the rows of the R2DBC searches into results; the vector and the lexical branches present them the same way. */
final class R2dbcSearchRowMapper {

    private R2dbcSearchRowMapper() {
    }

    /** A knowledge chunk, from a query without the product columns. */
    static SearchResult knowledge(Readable row) {
        return searchResult(row, row.get("title", String.class), row.get("section", String.class));
    }

    /** A chunk of either source; a product chunk gets its title and section from its metadata. */
    static SearchResult anySource(Readable row) {
        if (!ChunkSourceType.PRODUCT.name().equals(row.get("source_type", String.class))) {
            return knowledge(row);
        }
        String title = productTitle(row.get("category_en", String.class), row.get("category", String.class));
        String section = productSection(row.get("external_id", String.class),
                row.get("reference_price", BigDecimal.class), row.get("stock", Integer.class),
                row.get("in_stock", Boolean.class));
        return searchResult(row, title, section);
    }

    static ProductSearchResult product(Readable row) {
        return new ProductSearchResult(
                row.get("product_id", String.class),
                row.get("content", String.class),
                row.get("score", Double.class),
                row.get("category", String.class),
                row.get("category_en", String.class),
                row.get("reference_price", BigDecimal.class),
                row.get("stock", Integer.class),
                row.get("in_stock", Boolean.class));
    }

    private static SearchResult searchResult(Readable row, String title, String section) {
        return new SearchResult(
                row.get("id", UUID.class),
                row.get("document_id", UUID.class),
                row.get("source", String.class),
                title,
                section,
                row.get("chunk_index", Integer.class),
                row.get("content", String.class),
                row.get("score", Double.class));
    }

    private static String productTitle(String categoryEn, String categoryPt) {
        String raw = categoryEn != null && !categoryEn.isBlank() ? categoryEn : categoryPt;
        if (raw == null || raw.isBlank()) {
            return "Producto de catálogo";
        }
        String words = raw.replace('_', ' ').strip();
        return words.substring(0, 1).toUpperCase(Locale.ROOT) + words.substring(1);
    }

    private static String productSection(String externalId, BigDecimal referencePrice, int stock, boolean inStock) {
        String shortId = externalId != null && externalId.length() > 8
                ? externalId.substring(0, 8) : (externalId == null ? "catalog" : externalId);
        String priceText = referencePrice == null ? "Precio no disponible"
                : "R$ " + referencePrice.setScale(2, RoundingMode.HALF_UP).toPlainString();
        String stockText = inStock ? "En stock (" + stock + ")" : "Agotado";
        return "Ref. " + shortId + " · " + priceText + " · " + stockText;
    }
}
