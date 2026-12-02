package com.shoplab.retrieval.schema;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.support.SharedPostgres;
import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * V8 applied over a database that already holds chunks (V1 to V7): every one of them becomes searchable by text
 * without touching its embedding, and the GIN index serves the query (specs/LAB-35, SC-008).
 */
class RetrievalSchemaV8BackfillTests {

    private static final String LOCATION = "classpath:db/migration/retrieval";

    @Test
    void chunksCreatedBeforeV8GetTheirLexicalRepresentationWithoutChangingTheChunkTable() {
        PostgreSQLContainer postgres = SharedPostgres.instance();
        String database = "v8_backfill_" + UUID.randomUUID().toString().replace("-", "");
        new JdbcTemplate(new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(),
                postgres.getPassword())).execute("CREATE DATABASE " + database);
        String url = postgres.getJdbcUrl().replaceFirst("/[^/?]+(\\?|$)", "/" + database + "$1");
        DriverManagerDataSource dataSource = new DriverManagerDataSource(url, postgres.getUsername(),
                postgres.getPassword());
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);

        migrate(dataSource, "7");
        UUID document = seedDocumentWithChunks(jdbc);
        String chunkIdsBefore = chunkFingerprint(jdbc);
        migrate(dataSource, "8");

        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk_lexical", Integer.class))
                .isEqualTo(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk", Integer.class))
                .isEqualTo(3);
        assertThat(chunkFingerprint(jdbc)).isEqualTo(chunkIdsBefore);
        assertThat(jdbc.queryForList("""
                SELECT c.content FROM retrieval.chunk c JOIN retrieval.chunk_lexical l ON l.chunk_id = c.id
                WHERE l.content_tsv @@ to_tsquery('retrieval.shoplab_fts'::regconfig, 'bancario')
                """, String.class)).containsExactly("Pago con boleto bancário en 30 días");

        jdbc.update("DELETE FROM retrieval.document WHERE id = ?", document);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk_lexical", Integer.class)).isZero();
    }

    @Test
    void theGinIndexServesTheFullTextQuery() {
        PostgreSQLContainer postgres = SharedPostgres.instance();
        String database = "v8_explain_" + UUID.randomUUID().toString().replace("-", "");
        new JdbcTemplate(new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(),
                postgres.getPassword())).execute("CREATE DATABASE " + database);
        String url = postgres.getJdbcUrl().replaceFirst("/[^/?]+(\\?|$)", "/" + database + "$1");
        DriverManagerDataSource dataSource = new DriverManagerDataSource(url, postgres.getUsername(),
                postgres.getPassword());
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);

        migrate(dataSource, "8");
        seedDocumentWithChunks(jdbc);
        jdbc.execute("ANALYZE retrieval.chunk_lexical");

        List<String> plan = jdbc.execute((java.sql.Connection connection) -> {
            try (var statement = connection.createStatement()) {
                statement.execute("SET enable_seqscan = off");
                var rows = statement.executeQuery("EXPLAIN SELECT chunk_id FROM retrieval.chunk_lexical "
                        + "WHERE content_tsv @@ to_tsquery('retrieval.shoplab_fts'::regconfig, 'bancario')");
                List<String> lines = new java.util.ArrayList<>();
                while (rows.next()) {
                    lines.add(rows.getString(1));
                }
                return lines;
            }
        });

        assertThat(String.join("\n", plan)).contains("chunk_lexical_tsv_gin_idx");
    }

    private static void migrate(DriverManagerDataSource dataSource, String target) {
        Flyway.configure()
                .dataSource(dataSource)
                .schemas("retrieval")
                .defaultSchema("retrieval")
                .createSchemas(true)
                .locations(LOCATION)
                .target(target)
                .load()
                .migrate();
    }

    private static UUID seedDocumentWithChunks(JdbcTemplate jdbc) {
        UUID document = UUID.randomUUID();
        jdbc.update("INSERT INTO retrieval.document (id, source, title) VALUES (?, 'payments.md', 'Pagos')",
                document);
        String[] texts = {"Pago con boleto bancário en 30 días", "Devolución de productos", "Envíos a todo el país"};
        for (int index = 0; index < texts.length; index++) {
            jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content) VALUES (?, ?, ?)",
                    document, index, texts[index]);
        }
        return document;
    }

    private static String chunkFingerprint(JdbcTemplate jdbc) {
        return jdbc.queryForObject("SELECT string_agg(id::text || content, ',' ORDER BY chunk_index) "
                + "FROM retrieval.chunk", String.class);
    }
}
