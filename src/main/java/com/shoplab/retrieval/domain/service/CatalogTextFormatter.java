package com.shoplab.retrieval.domain.service;

import com.shoplab.retrieval.domain.model.CatalogProductSnapshot;
import com.shoplab.retrieval.domain.model.ProductChunkData;
import com.shoplab.retrieval.domain.model.ProductDimensions;
import com.shoplab.retrieval.domain.model.enums.ChunkSourceType;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;

/**
 * Deterministic formatter that builds natural-language text, structured JSONB metadata, and SHA-256 content hashes
 * for Olist catalog products without inventing commercial titles or embedding noisy hexadecimal product IDs.
 */
public class CatalogTextFormatter {

    private static final String UNKNOWN_CATEGORY_TEXT = "Sin categoría especificada";

    private final Map<String, String> categoryDescriptions;

    public CatalogTextFormatter(Map<String, String> categoryDescriptions) {
        this.categoryDescriptions = Map.copyOf(Objects.requireNonNull(categoryDescriptions));
    }

    public ProductChunkData format(CatalogProductSnapshot product) {
        Objects.requireNonNull(product, "product must not be null");
        if (product.productId() == null || product.productId().isBlank()) {
            throw new IllegalArgumentException("productId must not be blank");
        }
        String content = buildContent(product);
        String metadataJson = buildMetadataJson(product);
        String contentHash = sha256Hex(content + "\n" + metadataJson);
        return new ProductChunkData(product.productId(), content, metadataJson, contentHash);
    }

    private String buildContent(CatalogProductSnapshot product) {
        StringBuilder sb = new StringBuilder();
        sb.append("Producto de catálogo. Categoría: ");
        appendCategory(sb, product.categoryName(), product.categoryNameEn());
        sb.append('.');

        if (product.referencePrice() != null) {
            sb.append(" Precio de referencia: ")
                    .append(product.referencePrice().setScale(2, RoundingMode.HALF_UP).toPlainString())
                    .append(" BRL.");
        }
        if (product.stock() > 0) {
            sb.append(" Disponibilidad: en stock (").append(product.stock()).append(" unidades).");
        } else {
            sb.append(" Disponibilidad: agotado (0 unidades).");
        }
        appendSpecs(sb, product.weightG(), product.dimensions());
        return sb.toString();
    }

    private void appendCategory(StringBuilder sb, String categoryPt, String categoryEn) {
        String cleanPt = cleanSlug(categoryPt);
        String cleanEn = cleanSlug(categoryEn);
        String description = cleanPt == null ? null : categoryDescriptions.get(categoryPt.trim());

        if (description != null && !description.isBlank()) {
            sb.append(description);
            if (cleanEn != null) {
                sb.append(" | ").append(cleanEn);
            }
            if (cleanPt != null && !cleanPt.equalsIgnoreCase(cleanEn)) {
                sb.append(" | ").append(cleanPt);
            }
            return;
        }
        if (cleanEn != null && cleanPt != null && !cleanEn.equalsIgnoreCase(cleanPt)) {
            sb.append(cleanEn).append(" | ").append(cleanPt);
            return;
        }
        if (cleanEn != null) {
            sb.append(cleanEn);
            return;
        }
        if (cleanPt != null) {
            sb.append(cleanPt);
            return;
        }
        sb.append(UNKNOWN_CATEGORY_TEXT);
    }

    private static void appendSpecs(StringBuilder sb, Integer weightG, ProductDimensions dimensions) {
        boolean hasWeight = weightG != null && weightG > 0;
        boolean hasDimensions = dimensions != null && dimensions.lengthCm() != null
                && dimensions.heightCm() != null && dimensions.widthCm() != null;
        if (!hasWeight && !hasDimensions) {
            return;
        }
        sb.append(" Especificaciones físicas:");
        if (hasWeight) {
            sb.append(" peso ").append(weightG).append(" g");
            if (hasDimensions) {
                sb.append(',');
            }
        }
        if (hasDimensions) {
            sb.append(" dimensiones ")
                    .append(dimensions.lengthCm()).append('x')
                    .append(dimensions.heightCm()).append('x')
                    .append(dimensions.widthCm()).append(" cm");
        }
        sb.append('.');
    }

    private static String buildMetadataJson(CatalogProductSnapshot product) {
        StringBuilder json = new StringBuilder();
        json.append('{');
        appendStringField(json, "source_type", ChunkSourceType.PRODUCT.getMetadataValue());
        json.append(',');
        appendStringField(json, "product_id", product.productId().trim());

        if (hasText(product.categoryName())) {
            json.append(',');
            appendStringField(json, "category", product.categoryName().trim());
        }
        if (hasText(product.categoryNameEn())) {
            json.append(',');
            appendStringField(json, "category_en", product.categoryNameEn().trim());
        }
        if (product.referencePrice() != null) {
            json.append(",\"reference_price\":")
                    .append(product.referencePrice().setScale(2, RoundingMode.HALF_UP).toPlainString());
        }
        json.append(",\"stock\":").append(Math.max(0, product.stock()));
        json.append(",\"in_stock\":").append(product.stock() > 0);
        json.append('}');
        return json.toString();
    }

    private static void appendStringField(StringBuilder json, String key, String value) {
        json.append('"').append(escapeJson(key)).append("\":\"").append(escapeJson(value)).append('"');
    }

    private static String escapeJson(String raw) {
        StringBuilder out = new StringBuilder(raw.length());
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.toString();
    }

    private static String cleanSlug(String slug) {
        if (!hasText(slug)) {
            return null;
        }
        return slug.trim().replace('_', ' ');
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    private static String sha256Hex(String text) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(text.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm not available", ex);
        }
    }
}
