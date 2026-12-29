package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.DocumentCatalogPort;
import com.shoplab.retrieval.domain.model.DocumentSummary;
import com.shoplab.retrieval.domain.model.enums.IndexStatus;
import io.r2dbc.spi.Readable;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

/**
 * Lists the documents of the {@code retrieval} schema with the number of chunks stored for each (with or without
 * vector). The rows are read whole before the first one is emitted, so a slow consumer (an HTTP client that reads
 * little by little) never keeps a connection of the pool. Active unless {@code shoplab.persistence.mode=jdbc}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "r2dbc", matchIfMissing = true)
public class R2dbcDocumentCatalogAdapter implements DocumentCatalogPort {

    private static final String LIST_DOCUMENTS = """
            SELECT d.id, d.source, d.title, d.index_status, d.index_error, d.updated_at, d.indexed_at,
                   count(c.id) AS chunk_count
            FROM retrieval.document d
            LEFT JOIN retrieval.chunk c ON c.document_id = d.id AND c.source_type = 'KNOWLEDGE'
            WHERE d.source_type = 'KNOWLEDGE'
            GROUP BY d.id
            ORDER BY d.updated_at DESC, d.id
            """;

    private final DatabaseClient databaseClient;

    public R2dbcDocumentCatalogAdapter(DatabaseClient databaseClient) {
        this.databaseClient = databaseClient;
    }

    @Override
    public Flux<DocumentSummary> listDocuments() {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(LIST_DOCUMENTS)
                .map(R2dbcDocumentCatalogAdapter::toSummary)
                .all()
                .collectList()
                .flatMapMany(Flux::fromIterable));
    }

    private static DocumentSummary toSummary(Readable row) {
        Long chunkCount = row.get("chunk_count", Long.class);
        return new DocumentSummary(row.get("id", UUID.class), row.get("source", String.class),
                row.get("title", String.class), IndexStatus.fromExternalValue(row.get("index_status", String.class)),
                chunkCount == null ? 0 : chunkCount.intValue(), row.get("index_error", String.class),
                instant(row, "updated_at"), instant(row, "indexed_at"));
    }

    private static Instant instant(Readable row, String column) {
        OffsetDateTime value = row.get(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }
}
