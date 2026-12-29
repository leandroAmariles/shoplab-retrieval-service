package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import io.r2dbc.postgresql.api.PostgresqlConnection;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Readable;
import io.r2dbc.spi.Statement;
import io.r2dbc.spi.Wrapped;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Runs one read-only search in its own transaction, with its {@code SET LOCAL} settings, on a connection taken from the
 * pooled and observed {@code ConnectionFactory}. Cancelling the subscription stops the statement in PostgreSQL
 * (ADR-0041): cancelling a Reactor subscription alone leaves it running.
 *
 * <p>On cancellation the driver connection is found behind the pool and the proxy, a cancel request is sent and the
 * connection is closed for good, so a cancel request that arrives late can never hit the next statement of a reused
 * connection; the pool then drops it. When the search ends, well or not, the transaction is rolled back and the
 * connection goes back to the pool.
 */
final class R2dbcCancellableSearch {

    private static final Logger LOG = LoggerFactory.getLogger(R2dbcCancellableSearch.class);
    /** The cancel request opens a connection of its own: a hung network must not keep the slot of the pool. */
    private static final Duration CANCEL_TIMEOUT = Duration.ofSeconds(2);
    private static final int MAX_WRAPPERS = 8;

    private final ConnectionFactory connectionFactory;

    R2dbcCancellableSearch(ConnectionFactory connectionFactory) {
        this.connectionFactory = connectionFactory;
    }

    /** {@code SET LOCAL statement_timeout}; built from a validated number, never from a request. */
    static String statementTimeout(Duration timeout) {
        return "SET LOCAL statement_timeout = " + Math.max(1, timeout.toMillis());
    }

    /** The settings of a vector search: iterative scan, the validated {@code ef_search} and the statement timeout. */
    static List<String> vectorSettings(int efSearch, Duration timeout) {
        return List.of("SET LOCAL hnsw.iterative_scan = relaxed_order", "SET LOCAL hnsw.ef_search = " + efSearch,
                statementTimeout(timeout));
    }

    /** A query vector of the wrong size is rejected before a connection is asked for. */
    static <T> Mono<T> requireDimensions(float[] vector, Mono<T> search) {
        if (vector == null || vector.length != RetrievalConstants.EMBEDDING_DIMENSIONS) {
            return Mono.error(() -> ExceptionUtil.technical(ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH,
                    new IllegalArgumentException("The query vector does not have "
                            + RetrievalConstants.EMBEDDING_DIMENSIONS + " values")));
        }
        return search;
    }

    /**
     * @param settings literal {@code SET LOCAL} statements of the transaction
     * @param sql      the query, with positional parameters
     * @param args     the values of {@code $1}, {@code $2}... in that order
     * @param mapper   turns a row into a result
     */
    <T> Mono<List<T>> query(List<String> settings, String sql, List<Object> args, Function<Readable, T> mapper) {
        List<Object> values = new ArrayList<>(args);
        return R2dbcPersistenceErrors.translate(Mono.usingWhen(
                Mono.from(connectionFactory.create()),
                connection -> Mono.from(connection.beginTransaction())
                        .thenMany(Flux.fromIterable(settings).concatMap(setting -> execute(connection, setting)))
                        .then(Mono.defer(() -> select(connection, sql, values, mapper))),
                R2dbcCancellableSearch::release,
                (connection, error) -> release(connection),
                R2dbcCancellableSearch::cancel));
    }

    private static Mono<Void> execute(Connection connection, String sql) {
        return Flux.from(connection.createStatement(sql).execute())
                .concatMap(result -> result.getRowsUpdated())
                .then();
    }

    private static <T> Mono<List<T>> select(Connection connection, String sql, List<Object> args,
            Function<Readable, T> mapper) {
        Statement statement = connection.createStatement(sql);
        for (int index = 0; index < args.size(); index++) {
            statement.bind(index, args.get(index));
        }
        return Flux.from(statement.execute())
                .concatMap(result -> result.map(mapper::apply))
                .collectList();
    }

    private static Mono<Void> release(Connection connection) {
        return Mono.from(connection.rollbackTransaction())
                .onErrorComplete()
                .then(Mono.defer(() -> Mono.from(connection.close())))
                .onErrorComplete();
    }

    private static Mono<Void> cancel(Connection connection) {
        Mono<Void> close = Mono.defer(() -> Mono.from(connection.close())).onErrorComplete();
        PostgresqlConnection postgres = unwrap(connection);
        if (postgres == null) {
            LOG.warn("A cancelled search cannot reach the PostgreSQL connection; its statement keeps running");
            return release(connection);
        }
        return postgres.cancelRequest()
                .timeout(CANCEL_TIMEOUT)
                .onErrorComplete()
                .then(Mono.defer(() -> postgres.close().timeout(CANCEL_TIMEOUT)).onErrorComplete())
                .then(close);
    }

    /** The driver connection behind the pool and the proxy, or {@code null} when there is none. */
    static PostgresqlConnection unwrap(Connection connection) {
        Object current = connection;
        for (int depth = 0; depth < MAX_WRAPPERS; depth++) {
            if (current instanceof PostgresqlConnection postgres) {
                return postgres;
            }
            if (!(current instanceof Wrapped<?> wrapped)) {
                break;
            }
            Object next = wrapped.unwrap();
            if (next == current) {
                break;
            }
            current = next;
        }
        return null;
    }
}
