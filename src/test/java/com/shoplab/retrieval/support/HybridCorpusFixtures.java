package com.shoplab.retrieval.support;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * A small corpus with controlled vectors for the hybrid search tests (specs/LAB-35). The vectors are built around the
 * query vector so the vector branch ranks exactly the chunks meant to be "semantically close", while the chunks that
 * hold the literal term are far from it: the lexical branch has to find those.
 *
 * <p>Every row is named {@code lab35-*} so {@link #clean(JdbcTemplate)} removes only what {@link #seed} created.
 */
public final class HybridCorpusFixtures {

    public static final String MODEL = "bge-m3";
    public static final String OTHER_MODEL = "other-model";

    public static final String PAYMENTS_SOURCE = "lab35-payments.md";
    public static final String RETURNS_SOURCE = "lab35-returns.md";
    public static final String SHIPPING_SOURCE = "lab35-shipping.md";

    /** Holds the literal term {@code boleto bancário} and the deadline of 30 days; far from the query vector. */
    public static final String BOLETO = "Pago con boleto bancário: la acreditación demora 2 días hábiles y el plazo "
            + "para pagar es de 30 días.";
    public static final String CARDS = "Aceptamos tarjetas de crédito y débito en cuotas sin interés.";
    public static final String METHODS = "Medios de pago disponibles para completar tu compra.";
    public static final String PARAPHRASE = "Reembolsos y devoluciones: te devolvemos el dinero dentro de 10 días.";
    public static final String REPETITIVE = "devolución ".repeat(40) + "plazo";
    public static final String SHIPPING = "Envío estándar entre 3 y 7 días.";
    public static final String OTHER_MODEL_BOLETO = "boleto bancário de otro modelo de embeddings";
    public static final String NO_VECTOR_BOLETO = "boleto bancário sin vector todavía";

    public static final String PERFUME_ID = "lab35-perfume";
    public static final String SHOE_ID = "lab35-shoe";
    public static final String SHOE_OUT_ID = "lab35-shoe-out";
    public static final String PERFUME = "Producto de catálogo. Categoría: perfumery | perfumaria. "
            + "Precio de referencia: 89.90 BRL. Disponibilidad: en stock (12 unidades).";
    public static final String SHOE = "Producto de catálogo. Categoría: fashion_shoes | fashion_calcados. "
            + "Precio de referencia: 129.90 BRL. Disponibilidad: en stock (15 unidades).";
    public static final String SHOE_OUT = "Producto de catálogo. Categoría: fashion_shoes | fashion_calcados. "
            + "Precio de referencia: 99.00 BRL. Disponibilidad: agotado (0 unidades).";

    private static final String QUERY_KEY = "lab35-query";

    private HybridCorpusFixtures() {
    }

    /** The vector every "semantic" query of the tests embeds to. */
    public static float[] queryVector() {
        return DeterministicEmbeddingPort.vectorFor(QUERY_KEY);
    }

    public static void seed(JdbcTemplate jdbc) {
        clean(jdbc);
        UUID payments = insertDocument(jdbc, PAYMENTS_SOURCE, "Pagos");
        UUID returns = insertDocument(jdbc, RETURNS_SOURCE, "Devoluciones");
        UUID shipping = insertDocument(jdbc, SHIPPING_SOURCE, "Envíos");
        UUID catalog = jdbc.queryForObject("SELECT id FROM retrieval.document WHERE source = 'catalog:olist'",
                UUID.class);

        String payment = "{\"source_type\":\"knowledge\",\"topic\":\"payments\",\"type\":\"policy\","
                + "\"section\":\"Medios\"}";
        String returnPolicy = "{\"source_type\":\"knowledge\",\"topic\":\"returns\",\"type\":\"policy\","
                + "\"section\":\"Plazos\"}";
        String returnFaq = "{\"source_type\":\"knowledge\",\"topic\":\"returns\",\"type\":\"faq\"}";
        String shippingFaq = "{\"source_type\":\"knowledge\",\"topic\":\"shipping\",\"type\":\"faq\"}";

        knowledge(jdbc, payments, 0, BOLETO, payment, far("boleto"), MODEL);
        knowledge(jdbc, payments, 1, CARDS, payment, near(0.9, "cards"), MODEL);
        knowledge(jdbc, payments, 2, METHODS, payment, near(0.8, "methods"), MODEL);
        knowledge(jdbc, payments, 3, OTHER_MODEL_BOLETO, payment, far("other"), OTHER_MODEL);
        knowledgeWithoutVector(jdbc, payments, 4, NO_VECTOR_BOLETO, payment);
        knowledge(jdbc, returns, 0, PARAPHRASE, returnPolicy, near(0.95, "paraphrase"), MODEL);
        knowledge(jdbc, returns, 1, REPETITIVE, returnFaq, far("repetitive"), MODEL);
        knowledge(jdbc, shipping, 0, SHIPPING, shippingFaq, near(0.5, "shipping"), MODEL);

        product(jdbc, catalog, PERFUME_ID, PERFUME, "perfumaria", "perfumery", "89.90", 12, true, far("perfume"));
        product(jdbc, catalog, SHOE_ID, SHOE, "fashion_calcados", "fashion_shoes", "129.90", 15, true,
                near(0.9, "shoe"));
        product(jdbc, catalog, SHOE_OUT_ID, SHOE_OUT, "fashion_calcados", "fashion_shoes", "99.00", 0, false,
                near(0.85, "shoe-out"));
    }

    /**
     * Thousands of chunks without a term of the tests, so the planner sees a table where a full-text index pays off.
     * They have no embedding, so they are never eligible and never change what a search returns.
     */
    public static void addFiller(JdbcTemplate jdbc, int rows) {
        UUID filler = insertDocument(jdbc, "lab35-filler.md", "Relleno");
        jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content, metadata, source_type) "
                + "SELECT ?, i, 'relleno ' || md5(i::text) || ' ' || md5((i * 7)::text) || ' texto comun', "
                + "'{\"source_type\":\"knowledge\"}'::jsonb, 'KNOWLEDGE' FROM generate_series(1, ?) AS i",
                filler, rows);
        jdbc.execute("ANALYZE retrieval.chunk");
        jdbc.execute("ANALYZE retrieval.chunk_lexical");
    }

    public static void clean(JdbcTemplate jdbc) {
        jdbc.update("DELETE FROM retrieval.chunk WHERE source_type = 'PRODUCT' AND external_id LIKE 'lab35-%'");
        jdbc.update("DELETE FROM retrieval.document WHERE source LIKE 'lab35-%'");
    }

    /** A vector unrelated to the query (cosine close to 0). */
    private static float[] far(String key) {
        return DeterministicEmbeddingPort.vectorFor("lab35-far-" + key);
    }

    /** A vector with weight {@code closeness} on the query direction: the closer to 1, the more similar. */
    private static float[] near(double closeness, String key) {
        float[] query = queryVector();
        float[] noise = DeterministicEmbeddingPort.vectorFor("lab35-noise-" + key);
        float[] blend = new float[query.length];
        double norm = 0;
        for (int index = 0; index < blend.length; index++) {
            blend[index] = (float) (closeness * query[index] + (1 - closeness) * noise[index]);
            norm += blend[index] * blend[index];
        }
        float scale = (float) (1 / Math.sqrt(norm));
        for (int index = 0; index < blend.length; index++) {
            blend[index] *= scale;
        }
        return blend;
    }

    private static String literal(float[] vector) {
        StringBuilder text = new StringBuilder("[");
        for (int index = 0; index < vector.length; index++) {
            text.append(index == 0 ? "" : ",").append(vector[index]);
        }
        return text.append(']').toString();
    }

    private static UUID insertDocument(JdbcTemplate jdbc, String source, String title) {
        return jdbc.queryForObject(
                "INSERT INTO retrieval.document (source, title, metadata, index_status, indexed_at, source_type) "
                        + "VALUES (?, ?, '{\"source_type\":\"knowledge\"}'::jsonb, 'INDEXED', now(), 'KNOWLEDGE') "
                        + "RETURNING id", UUID.class, source, title);
    }

    private static void knowledge(JdbcTemplate jdbc, UUID document, int index, String content, String metadata,
            float[] vector, String model) {
        jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content, embedding, embedding_model, "
                + "metadata, source_type) VALUES (?, ?, ?, ?::public.vector, ?, ?::jsonb, 'KNOWLEDGE')",
                document, index, content, literal(vector), model, metadata);
    }

    private static void knowledgeWithoutVector(JdbcTemplate jdbc, UUID document, int index, String content,
            String metadata) {
        jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content, metadata, source_type) "
                + "VALUES (?, ?, ?, ?::jsonb, 'KNOWLEDGE')", document, index, content, metadata);
    }

    private static void product(JdbcTemplate jdbc, UUID catalog, String externalId, String content, String category,
            String categoryEn, String price, int stock, boolean inStock, float[] vector) {
        String metadata = "{\"source_type\":\"product\",\"product_id\":\"" + externalId + "\",\"category\":\""
                + category + "\",\"category_en\":\"" + categoryEn + "\",\"reference_price\":" + price
                + ",\"stock\":" + stock + ",\"in_stock\":" + inStock + "}";
        jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content, embedding, embedding_model, "
                + "metadata, source_type, external_id) VALUES (?, nextval('retrieval.catalog_chunk_index_seq'), ?, "
                + "?::public.vector, ?, ?::jsonb, 'PRODUCT', ?)",
                catalog, content, literal(vector), MODEL, metadata, externalId);
    }
}
