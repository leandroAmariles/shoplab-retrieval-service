package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.domain.model.ChunkEmbedding;
import com.shoplab.retrieval.domain.model.IngestedDocument;
import com.shoplab.retrieval.domain.model.ParsedChunk;
import com.shoplab.retrieval.domain.model.ParsedDocument;
import com.shoplab.retrieval.domain.model.PendingDocument;
import com.shoplab.retrieval.domain.model.SearchResult;
import com.shoplab.retrieval.domain.model.enums.DocumentFormat;
import com.shoplab.retrieval.domain.model.enums.IndexScope;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

/**
 * Vectors are stored over R2DBC per document, all or nothing and only while the document keeps the version that was
 * read (ADR-0017, specs/LAB-138 US1); the similarity search, still on JDBC until LAB-139, finds what R2DBC stored.
 */
class R2dbcEmbeddingStoreAdapterIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final String MODEL_A = "test-model-a";
    private static final String MODEL_B = "test-model-b";
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Autowired
    private R2dbcEmbeddingStoreAdapter store;

    @Autowired
    private R2dbcKnowledgeBaseAdapter knowledgeBase;

    @Autowired
    private KnowledgeVectorSearchPort search;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    private final DataSource dataSource = SharedPostgres.jdbcTemplate().getDataSource();

    @Autowired
    private MeterRegistry meters;

    /** Deletes and vacuums: an HNSW index keeps the entries of deleted rows until a vacuum. */
    @AfterEach
    void removeTestDocuments() {
        jdbc.update("DELETE FROM retrieval.document WHERE source LIKE 'test/r2emb-%'");
        jdbc.execute("VACUUM retrieval.chunk");
    }

    private IngestedDocument ingest(String source, String... texts) {
        List<ParsedChunk> chunks = new ArrayList<>();
        for (int index = 0; index < texts.length; index++) {
            chunks.add(new ParsedChunk(index, texts[index], "Seccion " + index));
        }
        return knowledgeBase.replaceDocument(new ParsedDocument(source, source, DocumentFormat.MARKDOWN, chunks))
                .block(TIMEOUT);
    }

    private PendingDocument read(String source) {
        return store.findDocuments(IndexScope.ALL, MODEL_A).filter(document -> document.source().equals(source))
                .blockFirst(TIMEOUT);
    }

    private List<String> sources(IndexScope scope, String model) {
        return store.findDocuments(scope, model).map(PendingDocument::source)
                .filter(source -> source.startsWith("test/r2emb-")).collectList().block(TIMEOUT);
    }

    private static List<ChunkEmbedding> vectorsOf(PendingDocument document) {
        return document.chunks().stream()
                .map(chunk -> new ChunkEmbedding(chunk.chunkId(), DeterministicEmbeddingPort.vectorFor(chunk.text())))
                .toList();
    }

    private static String literal(float[] vector) {
        StringBuilder text = new StringBuilder("[");
        for (int index = 0; index < vector.length; index++) {
            text.append(index == 0 ? "" : ",").append(vector[index]);
        }
        return text.append(']').toString();
    }

    private String state(UUID documentId) {
        return jdbc.queryForObject("""
                SELECT index_status || '|' || coalesce(index_error, '-') || '|' || (indexed_at IS NOT NULL)
                FROM retrieval.document WHERE id = ?
                """, String.class, documentId);
    }

    private int chunksWithVector(UUID documentId) {
        return jdbc.queryForObject("SELECT count(*) FROM retrieval.chunk WHERE document_id = ? "
                + "AND embedding IS NOT NULL AND embedding_model IS NOT NULL", Integer.class, documentId);
    }

    private void index(String source, String model) {
        PendingDocument document = read(source);
        assertThat(store.saveEmbeddings(document, vectorsOf(document), model).block(TIMEOUT)).isTrue();
    }

    @Test
    void findsOnlyThePendingDocumentsWithTheirChunksInOrder() {
        ingest("test/r2emb-pending.md", "primero", "segundo", "tercero");
        ingest("test/r2emb-done.md", "listo");
        index("test/r2emb-done.md", MODEL_A);

        List<PendingDocument> found = store.findDocuments(IndexScope.PENDING, MODEL_A)
                .filter(document -> document.source().startsWith("test/r2emb-")).collectList().block(TIMEOUT);

        assertThat(found).singleElement().satisfies(document -> {
            assertThat(document.source()).isEqualTo("test/r2emb-pending.md");
            assertThat(document.chunks()).extracting("text").containsExactly("primero", "segundo", "tercero");
            assertThat(document.chunks()).extracting("position").containsExactly(0, 1, 2);
            assertThat(document.version()).isNotNull();
        });
    }

    @Test
    void retryingAlsoGoesThroughTheFailedDocuments() {
        ingest("test/r2emb-failed.md", "uno");
        ingest("test/r2emb-new.md", "dos");
        store.markFailed(read("test/r2emb-failed.md"), "model down").block(TIMEOUT);

        assertThat(sources(IndexScope.PENDING, MODEL_A)).containsExactly("test/r2emb-new.md");
        assertThat(sources(IndexScope.RETRY, MODEL_A)).containsExactly("test/r2emb-failed.md", "test/r2emb-new.md");
    }

    @Test
    void anotherModelScopeFindsDocumentsWithVectorsOfOtherModelsButNotThoseAlreadyOnTheModel() {
        ingest("test/r2emb-a.md", "uno");
        ingest("test/r2emb-b.md", "dos");
        index("test/r2emb-a.md", MODEL_A);
        index("test/r2emb-b.md", MODEL_B);

        assertThat(sources(IndexScope.OTHER_MODEL, MODEL_A)).containsExactly("test/r2emb-b.md");
        assertThat(sources(IndexScope.OTHER_MODEL, MODEL_B)).containsExactly("test/r2emb-a.md");
        assertThat(sources(IndexScope.ALL, MODEL_A)).containsExactly("test/r2emb-a.md", "test/r2emb-b.md");
    }

    @Test
    void storesTheVectorsOfAllTheChunksWithTheModelAndMarksTheDocumentIndexed() {
        IngestedDocument stored = ingest("test/r2emb-save.md", "uno", "dos");
        PendingDocument document = read("test/r2emb-save.md");

        StepVerifier.create(store.saveEmbeddings(document, vectorsOf(document), MODEL_A))
                .expectNext(true).expectComplete().verify(TIMEOUT);

        assertThat(chunksWithVector(stored.documentId())).isEqualTo(2);
        assertThat(state(stored.documentId())).isEqualTo("INDEXED|-|true");
        assertThat(jdbc.queryForObject("""
                SELECT count(DISTINCT embedding_model) || '|' || min(embedding_model) FROM retrieval.chunk
                WHERE document_id = ?
                """, String.class, stored.documentId())).isEqualTo("1|" + MODEL_A);
        assertThat(jdbc.queryForObject("""
                SELECT embedding = ?::public.vector FROM retrieval.chunk WHERE document_id = ? AND chunk_index = 0
                """, Boolean.class, literal(DeterministicEmbeddingPort.vectorFor("uno")),
                stored.documentId())).isTrue();
    }

    @Test
    void theTextThePositionAndTheMetadataOfTheChunksStayAsTheyWere() {
        IngestedDocument stored = ingest("test/r2emb-intact.md", "uno", "dos");
        String before = chunkContents(stored.documentId());
        PendingDocument document = read("test/r2emb-intact.md");

        store.saveEmbeddings(document, vectorsOf(document), MODEL_A).block(TIMEOUT);

        assertThat(chunkContents(stored.documentId())).isEqualTo(before);
    }

    private String chunkContents(UUID documentId) {
        return jdbc.queryForObject("""
                SELECT string_agg(chunk_index || content || metadata::text, ';' ORDER BY chunk_index)
                FROM retrieval.chunk WHERE document_id = ?
                """, String.class, documentId);
    }

    @Test
    void doesNothingWhenTheDocumentWasIngestedAgainAfterItWasRead() {
        ingest("test/r2emb-stale.md", "version uno");
        PendingDocument readEarlier = read("test/r2emb-stale.md");
        IngestedDocument again = ingest("test/r2emb-stale.md", "version dos", "version tres");

        StepVerifier.create(store.saveEmbeddings(readEarlier, vectorsOf(readEarlier), MODEL_A))
                .expectNext(false).expectComplete().verify(TIMEOUT);

        assertThat(chunksWithVector(again.documentId())).isZero();
        assertThat(state(again.documentId())).isEqualTo("PENDING|-|false");
    }

    @Test
    void aBatchOfExactly500ChunksStoresEveryVectorBitByBitWithOneStatement() {
        String[] texts = new String[500];
        for (int index = 0; index < texts.length; index++) {
            texts[index] = "parrafo " + index;
        }
        IngestedDocument stored = ingest("test/r2emb-500.md", texts);
        PendingDocument document = read("test/r2emb-500.md");

        StepVerifier.create(store.saveEmbeddings(document, vectorsOf(document), MODEL_A))
                .expectNext(true).expectComplete().verify(TIMEOUT);

        assertThat(chunksWithVector(stored.documentId())).isEqualTo(500);
        assertThat(state(stored.documentId())).isEqualTo("INDEXED|-|true");
        for (int index = 0; index < texts.length; index++) {
            assertThat(jdbc.queryForObject("SELECT embedding = ?::public.vector AND embedding_model = ? "
                    + "FROM retrieval.chunk WHERE document_id = ? AND chunk_index = ?", Boolean.class,
                    literal(DeterministicEmbeddingPort.vectorFor(texts[index])), MODEL_A, stored.documentId(), index))
                    .as("the vector of chunk %d is stored bit by bit", index).isTrue();
        }
    }

    @Test
    void aBatchThatUpdatesFewerRowsThanItHasVectorsRollsTheDocumentBack() {
        IngestedDocument stored = ingest("test/r2emb-twice.md", "uno", "dos", "tres");
        PendingDocument document = read("test/r2emb-twice.md");
        List<ChunkEmbedding> vectors = new ArrayList<>(vectorsOf(document));
        // The same chunk twice: the statement updates it once, 3 rows for 4 vectors.
        vectors.add(vectors.get(0));

        StepVerifier.create(store.saveEmbeddings(document, vectors, MODEL_A))
                .expectNext(false).expectComplete().verify(TIMEOUT);

        assertThat(chunksWithVector(stored.documentId())).isZero();
        assertThat(state(stored.documentId())).isEqualTo("PENDING|-|false");
    }

    @Test
    void aVectorOfTheWrongSizeStoresNothing() {
        IngestedDocument stored = ingest("test/r2emb-size.md", "uno", "dos");
        PendingDocument document = read("test/r2emb-size.md");
        List<ChunkEmbedding> vectors = List.of(
                new ChunkEmbedding(document.chunks().get(0).chunkId(), new float[1024]),
                new ChunkEmbedding(document.chunks().get(1).chunkId(), new float[768]));

        StepVerifier.create(store.saveEmbeddings(document, vectors, MODEL_A))
                .expectErrorSatisfies(error -> assertThat(((HelpdeskException) error).getResponseCode())
                        .isEqualTo(ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH))
                .verify(TIMEOUT);

        assertThat(chunksWithVector(stored.documentId())).isZero();
        assertThat(state(stored.documentId())).isEqualTo("PENDING|-|false");
    }

    @Test
    void aChunkThatNoLongerExistsRollsTheWholeDocumentBack() {
        IngestedDocument stored = ingest("test/r2emb-gone.md", "uno", "dos");
        PendingDocument document = read("test/r2emb-gone.md");
        List<ChunkEmbedding> vectors = new ArrayList<>(vectorsOf(document));
        vectors.add(new ChunkEmbedding(UUID.randomUUID(), DeterministicEmbeddingPort.vectorFor("fantasma")));

        StepVerifier.create(store.saveEmbeddings(document, vectors, MODEL_A))
                .expectNext(false).expectComplete().verify(TIMEOUT);

        assertThat(chunksWithVector(stored.documentId())).isZero();
        assertThat(state(stored.documentId())).isEqualTo("PENDING|-|false");
    }

    @Test
    void aDocumentWithMoreChunksThanOneBatchIsStoredWholeOrNotAtAll() {
        String[] texts = new String[620];
        for (int index = 0; index < texts.length; index++) {
            texts[index] = "fragmento " + index;
        }
        IngestedDocument stored = ingest("test/r2emb-big.md", texts);
        PendingDocument document = read("test/r2emb-big.md");
        List<ChunkEmbedding> withGhost = new ArrayList<>(vectorsOf(document));
        withGhost.add(new ChunkEmbedding(UUID.randomUUID(), DeterministicEmbeddingPort.vectorFor("fantasma")));

        // The ghost chunk is in the second batch: the 500 vectors of the first one must be undone.
        StepVerifier.create(store.saveEmbeddings(document, withGhost, MODEL_A))
                .expectNext(false).expectComplete().verify(TIMEOUT);
        assertThat(chunksWithVector(stored.documentId())).isZero();

        StepVerifier.create(store.saveEmbeddings(document, vectorsOf(document), MODEL_A))
                .expectNext(true).expectComplete().verify(TIMEOUT);
        assertThat(chunksWithVector(stored.documentId())).isEqualTo(620);
        assertThat(state(stored.documentId())).isEqualTo("INDEXED|-|true");
        for (int index = 0; index < texts.length; index++) {
            assertThat(jdbc.queryForObject("SELECT embedding = ?::public.vector FROM retrieval.chunk "
                    + "WHERE document_id = ? AND chunk_index = ?", Boolean.class,
                    literal(DeterministicEmbeddingPort.vectorFor(texts[index])), stored.documentId(), index))
                    .as("the vector of chunk %d is stored bit by bit", index).isTrue();
        }
    }

    @Test
    void aNullVectorOrOneWithOneValueLessIsRejectedAndStoresNothing() {
        IngestedDocument stored = ingest("test/r2emb-bad.md", "uno", "dos");
        PendingDocument document = read("test/r2emb-bad.md");
        UUID first = document.chunks().get(0).chunkId();
        UUID second = document.chunks().get(1).chunkId();

        for (float[] bad : new float[][] {null, new float[1023]}) {
            List<ChunkEmbedding> vectors = List.of(new ChunkEmbedding(first, DeterministicEmbeddingPort
                    .vectorFor("uno")), new ChunkEmbedding(second, bad));

            StepVerifier.create(store.saveEmbeddings(document, vectors, MODEL_A))
                    .expectErrorSatisfies(error -> assertThat(((HelpdeskException) error).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH))
                    .verify(TIMEOUT);
        }

        assertThat(chunksWithVector(stored.documentId())).isZero();
        assertThat(state(stored.documentId())).isEqualTo("PENDING|-|false");
    }

    /** The next document may start loading its chunks at once; what must not happen is to keep a connection. */
    private void awaitNoConnectionAcquired() {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (meters.get("r2dbc.pool.acquired").gauge().value() != 0 && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(meters.get("r2dbc.pool.acquired").gauge().value()).isZero();
    }

    @Test
    void findingDocumentsHoldsNoConnectionWhileTheConsumerPausesBetweenDocuments() {
        for (IndexScope scope : IndexScope.values()) {
            ingest("test/r2emb-pause-" + scope + "-1.md", "uno");
            ingest("test/r2emb-pause-" + scope + "-2.md", "dos");
        }

        for (IndexScope scope : IndexScope.values()) {
            StepVerifier.create(store.findDocuments(scope, MODEL_A)
                            .filter(document -> document.source().startsWith("test/r2emb-pause-")), 1)
                    .expectNextCount(1)
                    .then(this::awaitNoConnectionAcquired)
                    .thenRequest(Long.MAX_VALUE)
                    .thenConsumeWhile(document -> true)
                    .expectComplete()
                    .verify(TIMEOUT);
        }
    }

    @Test
    void waitsForADocumentBeingReplacedAndThenDoesNotWriteVectorsOfTheOldContent() throws Exception {
        ingest("test/r2emb-race.md", "version uno");
        PendingDocument readEarlier = read("test/r2emb-race.md");
        IngestedDocument stored = ingest("test/r2emb-race.md", "version uno");
        UUID documentId = stored.documentId();

        try (Connection other = dataSource.getConnection()) {
            other.setAutoCommit(false);
            try (var lock = other.prepareStatement("SELECT 1 FROM retrieval.document WHERE id = ? FOR UPDATE")) {
                lock.setObject(1, documentId);
                lock.executeQuery();
            }

            Mono<Boolean> saving = store.saveEmbeddings(readEarlier, vectorsOf(readEarlier), MODEL_A).cache();
            saving.subscribe();
            Thread.sleep(500);
            assertThat(chunksWithVector(documentId)).isZero();

            try (var touch = other.prepareStatement("UPDATE retrieval.document SET updated_at = now() "
                    + "+ interval '1 second' WHERE id = ?")) {
                touch.setObject(1, documentId);
                touch.executeUpdate();
            }
            other.commit();

            StepVerifier.create(saving).expectNext(false).expectComplete().verify(TIMEOUT);
        }
        assertThat(chunksWithVector(documentId)).isZero();
        assertThat(state(documentId)).isEqualTo("PENDING|-|false");
    }

    @Test
    void otherDocumentsAreNotTouched() {
        ingest("test/r2emb-target.md", "uno");
        IngestedDocument bystander = ingest("test/r2emb-bystander.md", "otro");

        index("test/r2emb-target.md", MODEL_A);

        assertThat(chunksWithVector(bystander.documentId())).isZero();
        assertThat(state(bystander.documentId())).isEqualTo("PENDING|-|false");
    }

    @Test
    void reindexingReplacesTheVectorsAndTheModelOfTheWholeDocumentAtOnce() {
        IngestedDocument stored = ingest("test/r2emb-switch.md", "uno", "dos");
        index("test/r2emb-switch.md", MODEL_A);
        PendingDocument document = read("test/r2emb-switch.md");

        assertThat(store.saveEmbeddings(document, vectorsOf(document), MODEL_B).block(TIMEOUT)).isTrue();

        assertThat(jdbc.queryForObject("SELECT string_agg(DISTINCT embedding_model, ',') FROM retrieval.chunk "
                + "WHERE document_id = ?", String.class, stored.documentId())).isEqualTo(MODEL_B);
        assertThat(state(stored.documentId())).isEqualTo("INDEXED|-|true");
    }

    @Test
    void markingAFailureKeepsTheVectorsAndTheReason() {
        IngestedDocument stored = ingest("test/r2emb-error.md", "uno");
        index("test/r2emb-error.md", MODEL_A);
        PendingDocument document = read("test/r2emb-error.md");

        StepVerifier.create(store.markFailed(document, "The embedding model is not available"))
                .expectComplete().verify(TIMEOUT);

        assertThat(state(stored.documentId())).isEqualTo("ERROR|The embedding model is not available|false");
        assertThat(chunksWithVector(stored.documentId())).isEqualTo(1);
    }

    @Test
    void aFailureOfAnOldVersionDoesNotMarkADocumentIngestedAgain() {
        ingest("test/r2emb-late.md", "uno");
        PendingDocument readEarlier = read("test/r2emb-late.md");
        IngestedDocument again = ingest("test/r2emb-late.md", "dos");

        store.markFailed(readEarlier, "too late").block(TIMEOUT);

        assertThat(state(again.documentId())).isEqualTo("PENDING|-|false");
    }

    @Test
    void aFailedDocumentBecomesIndexedWhenTheRetryWorks() {
        IngestedDocument stored = ingest("test/r2emb-retry.md", "uno");
        store.markFailed(read("test/r2emb-retry.md"), "down").block(TIMEOUT);
        PendingDocument document = read("test/r2emb-retry.md");

        assertThat(store.saveEmbeddings(document, vectorsOf(document), MODEL_A).block(TIMEOUT)).isTrue();

        assertThat(state(stored.documentId())).isEqualTo("INDEXED|-|true");
    }

    @Test
    void theVectorsStoredOverR2dbcAreFoundByTheSearchNearestFirst() {
        ingest("test/r2emb-search-a.md", "plazo de devolucion", "costo de envio", "horario de atencion");
        index("test/r2emb-search-a.md", MODEL_A);
        ingest("test/r2emb-search-b.md", "plazo de devolucion");
        index("test/r2emb-search-b.md", MODEL_B);

        List<SearchResult> results = search.search(DeterministicEmbeddingPort.vectorFor("plazo de devolucion"),
                MODEL_A, 10).block(TIMEOUT);

        assertThat(results).hasSize(3);
        assertThat(results.get(0).text()).isEqualTo("plazo de devolucion");
        assertThat(results.get(0).source()).isEqualTo("test/r2emb-search-a.md");
        assertThat(results.get(0).score()).isGreaterThan(0.99);
        assertThat(results).extracting(SearchResult::source).containsOnly("test/r2emb-search-a.md");
    }
}
