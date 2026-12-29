package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.ChunkEmbedding;
import com.shoplab.retrieval.domain.model.IngestedDocument;
import com.shoplab.retrieval.domain.model.ParsedChunk;
import com.shoplab.retrieval.domain.model.ParsedDocument;
import com.shoplab.retrieval.domain.model.PendingDocument;
import com.shoplab.retrieval.domain.model.enums.DocumentFormat;
import com.shoplab.retrieval.domain.model.enums.IndexScope;
import com.shoplab.retrieval.infrastructure.out.persistence.jdbc.JdbcEmbeddingStoreAdapter;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The write of the vectors of a whole document of 500 chunks of 1 024 dimensions, the biggest one the service stores
 * (ADR-0017), over R2DBC and over JDBC, measured end to end: transaction, {@code FOR UPDATE}, the write of the
 * vectors and the mark as indexed (specs/LAB-138, SC-002). R2DBC writes each batch of 500 with one
 * {@code UPDATE ... FROM unnest(...)}; written row by row it was about 1.7 times slower than JDBC.
 *
 * <p>Both run against the same database and the same document, alternating, after a warm-up whose results are
 * discarded. The test asserts that the median of R2DBC is at most 1.25 times the median of JDBC (a shared runner is
 * noisy; locally R2DBC is faster). The strict comparison for {@code validation.md} is the printed pair of medians
 * with more samples: {@code -Dretrieval.benchmark.samples=9}. The JDBC adapter is created by hand because its bean
 * does not exist in {@code r2dbc} mode.
 */
class BatchVectorWriteComparisonIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final int CHUNKS = 500;
    private static final int WARM_UPS = Integer.getInteger("retrieval.benchmark.warmups", 2);
    private static final int SAMPLES = Integer.getInteger("retrieval.benchmark.samples", 7);
    private static final double MAX_RATIO = Double.parseDouble(
            System.getProperty("retrieval.benchmark.max-ratio", "1.25"));
    private static final String SOURCE = "test/r2emb-benchmark-500.md";
    private static final String MODEL = "benchmark-model";
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    @Autowired
    private R2dbcKnowledgeBaseAdapter knowledgeBase;

    @Autowired
    private R2dbcEmbeddingStoreAdapter r2dbcStore;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    private final TransactionTemplate transactionTemplate =
            new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));

    @AfterEach
    void removeTheDocument() {
        jdbc.update("DELETE FROM retrieval.document WHERE source = ?", SOURCE);
        jdbc.execute("VACUUM retrieval.chunk");
    }

    @Test
    void writingTheVectorsOf500ChunksOverR2dbcIsAsFastAsOverJdbc() {
        JdbcEmbeddingStoreAdapter jdbcStore = new JdbcEmbeddingStoreAdapter(jdbc, transactionTemplate);
        List<ParsedChunk> chunks = new ArrayList<>();
        for (int index = 0; index < CHUNKS; index++) {
            chunks.add(new ParsedChunk(index, "fragmento de prueba " + index, "Seccion " + (index % 10)));
        }
        IngestedDocument stored = knowledgeBase.replaceDocument(
                new ParsedDocument(SOURCE, SOURCE, DocumentFormat.MARKDOWN, chunks)).block(TIMEOUT);
        PendingDocument document = r2dbcStore.findDocuments(IndexScope.ALL, MODEL)
                .filter(candidate -> candidate.source().equals(SOURCE)).blockFirst(TIMEOUT);
        List<ChunkEmbedding> vectors = document.chunks().stream().map(chunk -> new ChunkEmbedding(chunk.chunkId(),
                DeterministicEmbeddingPort.vectorFor(chunk.text()))).toList();
        assertThat(vectors).hasSize(CHUNKS);

        Supplier<Boolean> overR2dbc = () -> r2dbcStore.saveEmbeddings(document, vectors, MODEL).block(TIMEOUT);
        Supplier<Boolean> overJdbc = () -> jdbcStore.saveEmbeddings(document, vectors, MODEL).block(TIMEOUT);
        for (int warmUp = 0; warmUp < WARM_UPS; warmUp++) {
            assertThat(overR2dbc.get()).isTrue();
            assertThat(overJdbc.get()).isTrue();
        }

        List<Long> r2dbcNanos = new ArrayList<>();
        List<Long> jdbcNanos = new ArrayList<>();
        for (int sample = 0; sample < SAMPLES; sample++) {
            // Alternating, and swapping who goes first, so neither one always pays for the work of the other.
            boolean r2dbcFirst = sample % 2 == 0;
            for (int turn = 0; turn < 2; turn++) {
                boolean r2dbcTurn = (turn == 0) == r2dbcFirst;
                long start = System.nanoTime();
                assertThat((r2dbcTurn ? overR2dbc : overJdbc).get()).isTrue();
                (r2dbcTurn ? r2dbcNanos : jdbcNanos).add(System.nanoTime() - start);
            }
        }

        double r2dbcMedian = medianMillis(r2dbcNanos);
        double jdbcMedian = medianMillis(jdbcNanos);
        System.out.printf("BENCHMARK 500 chunks x 1024 dims, %d samples after %d warm-ups: R2DBC median %.1f ms, "
                + "JDBC median %.1f ms, ratio %.2f (R2DBC %s, JDBC %s)%n", SAMPLES, WARM_UPS, r2dbcMedian,
                jdbcMedian, r2dbcMedian / jdbcMedian, millis(r2dbcNanos), millis(jdbcNanos));

        assertThat(r2dbcMedian).as("median R2DBC %.1f ms against JDBC %.1f ms", r2dbcMedian, jdbcMedian)
                .isLessThanOrEqualTo(jdbcMedian * MAX_RATIO);

        // The last write of the loop may have been JDBC's: wipe the vectors and let R2DBC store them all again.
        jdbc.update("UPDATE retrieval.chunk SET embedding = NULL, embedding_model = NULL WHERE document_id = ?",
                stored.documentId());
        assertThat(overR2dbc.get()).isTrue();
        assertEveryVectorIsStoredBitByBit(stored, vectors);
    }

    private void assertEveryVectorIsStoredBitByBit(IngestedDocument stored, List<ChunkEmbedding> vectors) {
        assertThat(jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk WHERE document_id = ? "
                + "AND embedding_model = ?", Integer.class, stored.documentId(), MODEL)).isEqualTo(CHUNKS);
        for (ChunkEmbedding vector : vectors) {
            StringBuilder literal = new StringBuilder("[");
            for (int index = 0; index < vector.vector().length; index++) {
                literal.append(index == 0 ? "" : ",").append(vector.vector()[index]);
            }
            assertThat(jdbc.queryForObject("SELECT embedding = ?::public.vector FROM retrieval.chunk WHERE id = ?",
                    Boolean.class, literal.append(']').toString(), vector.chunkId()))
                    .as("vector of chunk %s", vector.chunkId()).isTrue();
        }
    }

    private static double medianMillis(List<Long> nanos) {
        List<Long> sorted = new ArrayList<>(nanos);
        Collections.sort(sorted);
        int middle = sorted.size() / 2;
        long median = sorted.size() % 2 == 1 ? sorted.get(middle) : (sorted.get(middle - 1) + sorted.get(middle)) / 2;
        return median / 1_000_000.0;
    }

    private static String millis(List<Long> nanos) {
        return nanos.stream().map(value -> String.format("%.0f", value / 1_000_000.0)).toList().toString();
    }
}
