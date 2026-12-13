package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.shoplab.retrieval.application.port.out.EmbeddingMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.application.port.out.EmbeddingStorePort;
import com.shoplab.retrieval.application.port.out.LexicalSearchPort;
import com.shoplab.retrieval.application.usecase.HybridSearchExecutor;
import com.shoplab.retrieval.application.usecase.MetadataFilterValidator;
import com.shoplab.retrieval.application.usecase.SearchChunksUseCase;
import com.shoplab.retrieval.config.EmbeddingProperties;
import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.domain.model.FusedHit;
import com.shoplab.retrieval.domain.model.HybridSearchOutcome;
import com.shoplab.retrieval.domain.model.MetadataFilterCriteria;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

/**
 * Compares the knowledge search through JDBC and through R2DBC over the data of the local compose (LAB-133). It is
 * skipped unless {@code -Dshoplab.poc.db=host:port/database} is given, so CI never runs it.
 */
@EnabledIfSystemProperty(named = "shoplab.poc.db", matches = ".+")
class R2dbcSearchParityTests {

    private static final int LIMIT = 5;
    private static final double TOLERANCE = 0.000001;
    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final int POOL_SIZE = 4;

    @Test
    void searchesReturnTheSameResultsThroughJdbcAndR2dbc() throws IOException {
        boolean forceIndex = Boolean.getBoolean("shoplab.poc.force-index");
        R2dbcSearchAdapters.VectorBinding binding = R2dbcSearchAdapters.VectorBinding.valueOf(
                System.getProperty("shoplab.poc.vector-binding", "codec").toUpperCase(Locale.ROOT));
        List<PocQuery> queries = queries();
        // With few rows the planner filters by type and sorts exactly: only ruling that out too makes it walk HNSW.
        Map<String, String> options = forceIndex
                ? Map.of("default_transaction_read_only", "on", "enable_seqscan", "off", "enable_bitmapscan", "off",
                        "enable_sort", "off")
                : Map.of("default_transaction_read_only", "on");

        try (PocConnections connections = PocConnections.open(target(), options, POOL_SIZE)) {
            RetrievalHybridProperties hybrid = RetrievalHybridProperties.defaults();
            EmbeddingPort embedding = storedVectors(queries);
            R2dbcSearchAdapters r2dbc = new R2dbcSearchAdapters(connections, binding, hybrid);
            SearchChunksUseCase throughJdbc = useCase(embedding,
                    new JdbcEmbeddingStoreAdapter(connections.jdbc(), connections.jdbcTransaction()),
                    new JdbcLexicalSearchAdapter(connections.jdbc(), hybrid), hybrid);
            SearchChunksUseCase throughR2dbc = useCase(embedding, r2dbc, r2dbc, hybrid);

            List<Comparison> comparisons = new ArrayList<>();
            for (PocQuery query : queries) {
                comparisons.add(compareVector(query, throughJdbc, throughR2dbc));
                comparisons.add(compareHybrid(query, throughJdbc, throughR2dbc));
            }
            List<String> plan = explain(connections, queries.get(0));
            writeReport(comparisons, binding, forceIndex, plan);

            if (forceIndex) {
                assertThat(plan).anyMatch(line -> line.contains("chunk_knowledge_embedding_hnsw_idx"));
            }

            assertThat(comparisons).hasSize(queries.size() * 2);
            assertThat(comparisons).filteredOn(comparison -> comparison.verdict() == Verdict.DISTINTO).isEmpty();
        }
    }

    private static Comparison compareVector(PocQuery query, SearchChunksUseCase jdbc, SearchChunksUseCase r2dbc) {
        List<Row> expected = rows(jdbc.search(query.question(), LIMIT).block(WAIT));
        List<Row> actual = rows(r2dbc.search(query.question(), LIMIT).block(WAIT));
        return new Comparison(query.id(), "VECTOR", verdict(expected, actual), expected, actual, "");
    }

    private static Comparison compareHybrid(PocQuery query, SearchChunksUseCase jdbc, SearchChunksUseCase r2dbc) {
        MetadataFilterCriteria filters = MetadataFilterCriteria.defaultKnowledge();
        HybridSearchOutcome<SearchResult> expected =
                jdbc.searchHybrid(query.question(), LIMIT, filters).block(WAIT);
        HybridSearchOutcome<SearchResult> actual =
                r2dbc.searchHybrid(query.question(), LIMIT, filters).block(WAIT);
        List<Row> expectedRows = fusedRows(expected);
        List<Row> actualRows = fusedRows(actual);
        String candidates = expected.vectorCandidates() + "/" + expected.lexicalCandidates() + " vs "
                + actual.vectorCandidates() + "/" + actual.lexicalCandidates();
        boolean sameRun = !expected.degraded() && !actual.degraded()
                && expected.vectorCandidates() == actual.vectorCandidates()
                && expected.lexicalCandidates() == actual.lexicalCandidates();
        Verdict verdict = sameRun ? verdict(expectedRows, actualRows) : Verdict.DISTINTO;
        return new Comparison(query.id(), "HYBRID", verdict, expectedRows, actualRows, candidates);
    }

    /**
     * IGUAL: same chunks, order, scores and branch ranks. IGUAL_CON_EMPATE: only chunks with the same score swap
     * places. An empty answer proves nothing, so it is DISTINTO.
     */
    static Verdict verdict(List<Row> expected, List<Row> actual) {
        if (expected.isEmpty() || expected.size() != actual.size()) {
            return Verdict.DISTINTO;
        }
        boolean sameOrder = true;
        for (int position = 0; position < expected.size(); position++) {
            sameOrder &= expected.get(position).matches(actual.get(position));
        }
        if (sameOrder) {
            return Verdict.IGUAL;
        }
        Map<String, Row> byChunk = actual.stream().collect(Collectors.toMap(Row::chunk, Function.identity()));
        for (int position = 0; position < expected.size(); position++) {
            Row wanted = expected.get(position);
            Row found = byChunk.get(wanted.chunk());
            boolean sameScores = found != null && wanted.sameScores(found);
            if (!sameScores || !wanted.sameScores(actual.get(position))) {
                return Verdict.DISTINTO;
            }
        }
        return Verdict.IGUAL_CON_EMPATE;
    }

    private static List<Row> rows(List<SearchResult> results) {
        return results.stream()
                .map(result -> new Row(result.chunkId().toString(), result.score(), 0.0, null, null, result))
                .toList();
    }

    private static List<Row> fusedRows(HybridSearchOutcome<SearchResult> outcome) {
        List<Row> rows = new ArrayList<>();
        for (FusedHit<SearchResult> hit : outcome.hits()) {
            rows.add(new Row(hit.hit().chunkId().toString(), hit.hit().score(), hit.fusedScore(), hit.vectorRank(),
                    hit.lexicalRank(), hit.hit()));
        }
        return rows;
    }

    private static SearchChunksUseCase useCase(EmbeddingPort embedding, EmbeddingStorePort store,
            LexicalSearchPort lexical, RetrievalHybridProperties hybrid) {
        EmbeddingMetricsPort metrics = mock(EmbeddingMetricsPort.class);
        return new SearchChunksUseCase(embedding, store, metrics, new EmbeddingProperties(null, null, null, null),
                new MetadataFilterValidator(), new HybridSearchExecutor(embedding, metrics, hybrid.settings()),
                lexical);
    }

    private static EmbeddingPort storedVectors(List<PocQuery> queries) {
        Map<String, float[]> byQuestion =
                queries.stream().collect(Collectors.toMap(PocQuery::question, PocQuery::vector));
        String model = queries.get(0).embeddingModel();
        return new EmbeddingPort() {
            @Override
            public Mono<List<float[]>> embed(List<String> texts, EmbeddingPurpose purpose) {
                return Mono.just(texts.stream().map(byQuestion::get).toList());
            }

            @Override
            public String modelName() {
                return model;
            }
        };
    }

    private static List<PocQuery> queries() throws IOException {
        try (InputStream file = R2dbcSearchParityTests.class.getResourceAsStream("/poc/queries.json")) {
            return List.of(JsonMapper.builder().build().readValue(file, PocQuery[].class));
        }
    }

    private static PocConnections.Target target() {
        String location = System.getProperty("shoplab.poc.db");
        int colon = location.indexOf(':');
        int slash = location.indexOf('/');
        return new PocConnections.Target(location.substring(0, colon),
                Integer.parseInt(location.substring(colon + 1, slash)), location.substring(slash + 1), "retrieval",
                System.getenv("SHOPLAB_POC_DB_PASSWORD"));
    }

    /** The plan of the vector search with the same session settings, to know whether the HNSW index was used. */
    private static List<String> explain(PocConnections connections, PocQuery query) {
        String sql = "EXPLAIN " + R2dbcSearchAdapters.vectorSearchSql();
        String literal = VectorLiteral.of(query.vector());
        return connections.client().sql("SET LOCAL hnsw.iterative_scan = relaxed_order").then()
                .thenMany(connections.client().sql(sql)
                        .bind(0, literal)
                        .bind(1, query.embeddingModel())
                        .bind(2, literal)
                        .bind(3, LIMIT)
                        .map(row -> row.get(0, String.class))
                        .all())
                .as(connections.transaction()::transactional)
                .map(line -> line.length() > 160 ? line.substring(0, 160) + "..." : line)
                .collectList()
                .block(WAIT);
    }

    private static void writeReport(List<Comparison> comparisons, R2dbcSearchAdapters.VectorBinding binding,
            boolean forceIndex, List<String> plan) throws IOException {
        StringBuilder report = new StringBuilder("## Paridad: binding=")
                .append(binding.name().toLowerCase(Locale.ROOT))
                .append(", indice forzado=").append(forceIndex ? "si" : "no").append("\n\n");
        report.append(comparisons.stream()
                .collect(Collectors.groupingBy(Comparison::verdict, Collectors.counting()))).append("\n\n");
        report.append("| Consulta | Modo | Veredicto | Resultados | Primer fragmento | Puntuación | Candidatos |\n");
        report.append("| --- | --- | --- | --- | --- | --- | --- |\n");
        for (Comparison comparison : comparisons) {
            Row first = comparison.expected().isEmpty() ? null : comparison.expected().get(0);
            report.append("| ").append(comparison.queryId()).append(" | ").append(comparison.mode()).append(" | ")
                    .append(comparison.verdict()).append(" | ")
                    .append(comparison.expected().size()).append('/').append(comparison.actual().size()).append(" | ")
                    .append(first == null ? "-" : first.result().source() + " #" + first.result().position())
                    .append(" | ")
                    .append(first == null ? "-" : String.format(Locale.ROOT, "%.6f", first.score()))
                    .append(" | ").append(comparison.candidates()).append(" |\n");
        }
        report.append("\n```text\n").append(String.join("\n", plan)).append("\n```\n");
        Path file = Path.of("target", "r2dbc-parity-" + binding.name().toLowerCase(Locale.ROOT)
                + (forceIndex ? "-forced" : "") + ".md");
        Files.writeString(file, report, StandardCharsets.UTF_8);
    }

    enum Verdict {
        IGUAL, IGUAL_CON_EMPATE, DISTINTO
    }

    /** One result of one way of searching; {@code result} carries the text fields, which must match too. */
    record Row(String chunk, double score, double fusedScore, Integer vectorRank, Integer lexicalRank,
            SearchResult result) {

        boolean sameScores(Row other) {
            return Math.abs(score - other.score) <= TOLERANCE
                    && Math.abs(fusedScore - other.fusedScore) <= TOLERANCE;
        }

        boolean matches(Row other) {
            return chunk.equals(other.chunk) && sameScores(other)
                    && java.util.Objects.equals(vectorRank, other.vectorRank)
                    && java.util.Objects.equals(lexicalRank, other.lexicalRank)
                    && result.title().equals(other.result.title())
                    && result.section().equals(other.result.section())
                    && result.text().equals(other.result.text());
        }
    }

    record Comparison(String queryId, String mode, Verdict verdict, List<Row> expected, List<Row> actual,
            String candidates) {
    }

    record PocQuery(String id, String question, String embeddingModel, float[] vector) {
    }
}
