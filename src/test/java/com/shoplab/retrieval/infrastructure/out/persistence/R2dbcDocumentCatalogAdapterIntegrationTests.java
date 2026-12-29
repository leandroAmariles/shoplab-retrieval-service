package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.domain.model.DocumentSummary;
import com.shoplab.retrieval.domain.model.enums.IndexStatus;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import com.shoplab.retrieval.support.SharedPostgres;
import io.micrometer.core.instrument.MeterRegistry;
import io.r2dbc.spi.ConnectionFactories;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

/**
 * The listing of documents over R2DBC (specs/LAB-138, US1): only knowledge documents, with their real chunk count, in
 * a stable order, and without holding a connection of the pool for a consumer that is slow.
 */
class R2dbcDocumentCatalogAdapterIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final String PREFIX = "r2dbc-list-test/";

    @Autowired
    private R2dbcDocumentCatalogAdapter adapter;

    private final JdbcTemplate jdbc = SharedPostgres.jdbcTemplate();

    @Autowired
    private MeterRegistry meters;

    @BeforeEach
    @AfterEach
    void removeTestDocuments() {
        jdbc.update("DELETE FROM retrieval.document WHERE source LIKE ?", PREFIX + "%");
    }

    private UUID document(String name, String status, String updatedAt, int chunks, int withVector) {
        UUID id = jdbc.queryForObject("""
                INSERT INTO retrieval.document (source, title, index_status, index_error, indexed_at, updated_at)
                VALUES (?, ?, ?, ?, CASE WHEN ? = 'INDEXED' THEN now() END, ?::timestamptz) RETURNING id
                """, UUID.class, PREFIX + name, "T " + name, status, "ERROR".equals(status) ? "boom" : null, status,
                updatedAt);
        for (int index = 0; index < chunks; index++) {
            if (index < withVector) {
                jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content, embedding, "
                        + "embedding_model) VALUES (?, ?, ?, ?::public.vector, 'test-model')", id, index, "texto",
                        vectorLiteral());
            } else {
                jdbc.update("INSERT INTO retrieval.chunk (document_id, chunk_index, content) VALUES (?, ?, ?)", id,
                        index, "texto");
            }
        }
        return id;
    }

    private static String vectorLiteral() {
        StringBuilder literal = new StringBuilder("[");
        float[] vector = DeterministicEmbeddingPort.vectorFor("lista");
        for (int index = 0; index < vector.length; index++) {
            literal.append(index == 0 ? "" : ",").append(vector[index]);
        }
        return literal.append(']').toString();
    }

    private List<DocumentSummary> listed() {
        return adapter.listDocuments().filter(summary -> summary.name().startsWith(PREFIX)).collectList()
                .block(TIMEOUT);
    }

    private double acquiredConnections() {
        return meters.get("r2dbc.pool.acquired").gauge().value();
    }

    @Test
    void listsOnlyKnowledgeDocumentsWithTheirRealChunkCountStateAndTimes() {
        UUID indexed = document("indexed.md", "INDEXED", "2026-01-03T10:00:00Z", 3, 2);
        UUID failed = document("failed.md", "ERROR", "2026-01-02T10:00:00Z", 1, 0);
        UUID pending = document("pending.md", "PENDING", "2026-01-01T10:00:00Z", 0, 0);

        List<DocumentSummary> summaries = adapter.listDocuments().collectList().block(TIMEOUT);

        assertThat(summaries).extracting(DocumentSummary::name).doesNotContain("catalog:olist");
        assertThat(listed()).extracting(DocumentSummary::id).containsExactly(indexed, failed, pending);
        assertThat(listed()).extracting(DocumentSummary::status)
                .containsExactly(IndexStatus.INDEXED, IndexStatus.ERROR, IndexStatus.PENDING);
        assertThat(listed()).extracting(DocumentSummary::chunkCount).containsExactly(3, 1, 0);
        DocumentSummary failedSummary = listed().get(1);
        assertThat(failedSummary.error()).isEqualTo("boom");
        assertThat(failedSummary.indexedAt()).isNull();
        assertThat(failedSummary.updatedAt()).isEqualTo(java.time.Instant.parse("2026-01-02T10:00:00Z"));
        assertThat(listed().get(0).indexedAt()).isNotNull();
    }

    @Test
    void documentsWithTheSameTimeComeInTheOrderOfTheirId() {
        UUID first = document("tie-a.md", "PENDING", "2026-02-01T10:00:00Z", 1, 0);
        UUID second = document("tie-b.md", "PENDING", "2026-02-01T10:00:00Z", 1, 0);

        // PostgreSQL sorts a uuid by its bytes without sign, which is the order of its text; UUID.compareTo is signed.
        boolean firstGoesFirst = first.toString().compareTo(second.toString()) < 0;

        assertThat(listed()).extracting(DocumentSummary::id)
                .containsExactly(firstGoesFirst ? first : second, firstGoesFirst ? second : first);
    }

    @Test
    void doesNotHoldAConnectionWhileTheConsumerIsSlow() {
        document("slow-a.md", "PENDING", "2026-03-01T10:00:00Z", 1, 0);
        document("slow-b.md", "PENDING", "2026-03-02T10:00:00Z", 1, 0);
        document("slow-c.md", "PENDING", "2026-03-03T10:00:00Z", 1, 0);

        StepVerifier.create(adapter.listDocuments().filter(summary -> summary.name().startsWith(PREFIX)), 1)
                .expectNextCount(1)
                .then(() -> assertThat(acquiredConnections()).isZero())
                .thenRequest(1)
                .expectNextCount(1)
                .then(() -> assertThat(acquiredConnections()).isZero())
                .thenRequest(1)
                .expectNextCount(1)
                .verifyComplete();
        assertThat(acquiredConnections()).isZero();
    }

    @Test
    void cancellingTheListingLeavesNoConnectionAndTheNextOneWorks() {
        document("cancel-a.md", "PENDING", "2026-04-01T10:00:00Z", 1, 0);
        document("cancel-b.md", "PENDING", "2026-04-02T10:00:00Z", 1, 0);

        StepVerifier.create(adapter.listDocuments().filter(summary -> summary.name().startsWith(PREFIX)).take(1))
                .expectNextCount(1)
                .verifyComplete();
        StepVerifier.create(Flux.range(0, 20).flatMap(number -> adapter.listDocuments().take(1), 10).count())
                .expectNext(20L)
                .verifyComplete();

        assertThat(acquiredConnections()).isZero();
        assertThat(listed()).hasSize(2);
    }

    @Test
    void anUnreachableDatabaseIsATechnicalFailureWithoutAResponse() {
        R2dbcDocumentCatalogAdapter broken = new R2dbcDocumentCatalogAdapter(DatabaseClient.create(
                ConnectionFactories.get("r2dbc:postgresql://nobody:nothing@127.0.0.1:1/none?connectTimeout=PT1S")));

        StepVerifier.create(broken.listDocuments())
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(HelpdeskException.class);
                    assertThat(((HelpdeskException) error).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.DATABASE_UNAVAILABLE);
                })
                .verify(TIMEOUT);
    }
}
