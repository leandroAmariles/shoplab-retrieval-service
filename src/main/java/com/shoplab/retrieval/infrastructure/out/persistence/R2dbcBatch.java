package com.shoplab.retrieval.infrastructure.out.persistence;

import io.r2dbc.spi.Statement;
import java.util.ArrayList;
import java.util.List;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Writes many rows with one prepared statement per batch: {@code Statement.bind} for each row and
 * {@code Statement.add()} between rows (never after the last one), which the driver sends pipelined. It runs on the
 * connection of the transaction that is active, if any, and splits the rows in batches that never exceed the size
 * the service had with JDBC.
 */
final class R2dbcBatch {

    private R2dbcBatch() {
    }

    /** Binds the parameters of one row, from index 0. */
    @FunctionalInterface
    interface RowBinder<T> {

        void bind(Statement statement, T row);
    }

    /**
     * Executes {@code sql} once per row and emits the number of rows each one affected, in order. Emits nothing for
     * no rows, and opens no statement.
     */
    static <T> Flux<Long> execute(DatabaseClient databaseClient, String sql, List<T> rows, int maxBatchSize,
            RowBinder<T> binder) {
        if (rows.isEmpty()) {
            return Flux.empty();
        }
        return databaseClient.inConnectionMany(connection -> Flux.fromIterable(partition(rows, maxBatchSize))
                .concatMap(batch -> {
                    Statement statement = connection.createStatement(sql);
                    for (int index = 0; index < batch.size(); index++) {
                        if (index > 0) {
                            statement.add();
                        }
                        binder.bind(statement, batch.get(index));
                    }
                    return Flux.from(statement.execute())
                            .concatMap(result -> Mono.from(result.getRowsUpdated()).defaultIfEmpty(0L));
                }));
    }

    /** Binds a text that may be null: {@code bind} throws for a null, so a null is bound with its type. */
    static void bindNullable(Statement statement, int index, String value) {
        if (value == null) {
            statement.bindNull(index, String.class);
        } else {
            statement.bind(index, value);
        }
    }

    private static <T> List<List<T>> partition(List<T> rows, int size) {
        List<List<T>> batches = new ArrayList<>();
        for (int from = 0; from < rows.size(); from += size) {
            batches.add(rows.subList(from, Math.min(rows.size(), from + size)));
        }
        return batches;
    }
}
