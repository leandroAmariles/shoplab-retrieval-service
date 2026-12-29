package com.shoplab.retrieval.infrastructure.out.persistence.jdbc;

import com.shoplab.retrieval.application.port.out.KnowledgeBasePort;
import com.shoplab.retrieval.domain.model.IngestedDocument;
import com.shoplab.retrieval.domain.model.ParsedChunk;
import com.shoplab.retrieval.domain.model.ParsedDocument;
import com.shoplab.retrieval.domain.model.enums.KnowledgeTopic;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.out.blocking.BlockingCalls;
import java.util.Locale;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.DependsOn;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import reactor.core.publisher.Mono;

/**
 * Stores documents and chunks in the {@code retrieval} schema, which only this module reads and writes. The chunks
 * are stored without vector and the document is left pending: the embeddings step (specs/LAB-21) completes them.
 * Blocking JDBC runs through {@link BlockingCalls}.
 */
@Component
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "jdbc")
@DependsOn("moduleSchemaMigrator")
public class JdbcKnowledgeBaseAdapter implements KnowledgeBasePort {

    private static final int BATCH_SIZE = 500;
    private static final Pattern KB_TOPIC_PATTERN = Pattern.compile(
            "^(shipping|returns|warranty|payments|privacy)-");
    private static final Pattern KB_FAQ_PATTERN = Pattern.compile("(^|[-_])faq([-_.]|$)", Pattern.CASE_INSENSITIVE);

    private static final String UPSERT_DOCUMENT = """
            INSERT INTO retrieval.document (source, title, metadata)
            VALUES (?, ?, jsonb_build_object('format', ?::text))
            ON CONFLICT (source) DO UPDATE
            SET title = EXCLUDED.title, metadata = EXCLUDED.metadata, updated_at = now(),
                index_status = 'PENDING', index_error = NULL, indexed_at = NULL
            RETURNING id, (xmax = 0) AS inserted
            """;
    private static final String DELETE_CHUNKS = "DELETE FROM retrieval.chunk WHERE document_id = ?";
    private static final String INSERT_CHUNK = """
            INSERT INTO retrieval.chunk (document_id, chunk_index, content, metadata, source_type)
            VALUES (?, ?, ?, jsonb_strip_nulls(jsonb_build_object('source_type', 'knowledge', 'document', ?::text,
                    'section', ?::text, 'position', ?::int, 'topic', ?::text, 'type', ?::text)), 'KNOWLEDGE')
            """;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;

    public JdbcKnowledgeBaseAdapter(JdbcTemplate jdbc, TransactionTemplate transaction) {
        this.jdbc = jdbc;
        this.transaction = transaction;
    }

    @Override
    public Mono<IngestedDocument> replaceDocument(ParsedDocument parsed) {
        return BlockingCalls.call(() -> transaction.execute(status -> store(parsed)))
                .onErrorMap(error -> error instanceof DataAccessException || error instanceof TransactionException,
                        error -> ExceptionUtil.technical(ResponseCodeEnum.DATABASE_UNAVAILABLE, error));
    }

    /**
     * {@code xmax = 0} on the returned row tells an insert from an update of an existing source in the same statement,
     * so two uploads of the same name cannot race on "did it exist?".
     */
    private IngestedDocument store(ParsedDocument parsed) {
        Upserted upserted = jdbc.queryForObject(UPSERT_DOCUMENT, (rs, row) -> new Upserted(
                rs.getObject("id", UUID.class), rs.getBoolean("inserted")), parsed.name(), parsed.title(),
                parsed.format().getExternalValue());
        UUID documentId = upserted.id();
        jdbc.update(DELETE_CHUNKS, documentId);
        jdbc.batchUpdate(INSERT_CHUNK, parsed.chunks(), BATCH_SIZE, (statement, chunk) -> bind(statement, documentId,
                parsed.name(), chunk));
        return new IngestedDocument(documentId, parsed.name(), parsed.title(), parsed.chunks().size(),
                !upserted.inserted());
    }

    private record Upserted(UUID id, boolean inserted) {
    }

    private static void bind(java.sql.PreparedStatement statement, UUID documentId, String document, ParsedChunk chunk)
            throws java.sql.SQLException {
        String topic = extractTopic(document);
        String docType = topic == null ? null : (KB_FAQ_PATTERN.matcher(document).find() ? "faq" : "policy");
        statement.setObject(1, documentId);
        statement.setInt(2, chunk.position());
        statement.setString(3, chunk.text());
        statement.setString(4, document);
        statement.setString(5, chunk.section());
        statement.setInt(6, chunk.position());
        statement.setString(7, topic);
        statement.setString(8, docType);
    }

    private static String extractTopic(String documentName) {
        if (documentName == null) {
            return null;
        }
        Matcher matcher = KB_TOPIC_PATTERN.matcher(documentName.toLowerCase(Locale.ROOT));
        if (!matcher.find()) {
            return null;
        }
        KnowledgeTopic topic = KnowledgeTopic.fromExternalValue(matcher.group(1));
        return topic == null ? null : topic.getExternalValue();
    }
}
