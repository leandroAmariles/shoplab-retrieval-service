package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.config.RetrievalHybridProperties;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.support.SharedPostgres;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.proxy.ProxyConnectionFactory;
import io.r2dbc.proxy.core.QueryExecutionInfo;
import io.r2dbc.proxy.core.QueryInfo;
import io.r2dbc.proxy.listener.ProxyExecutionListener;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import io.r2dbc.spi.Option;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** What the tests of the R2DBC searches share: small observed pools, a lock on a table and the activity view. */
final class R2dbcSearchTestSupport {

    private R2dbcSearchTestSupport() {
    }

    /** A pool of its own over the shared container, observed by r2dbc-proxy like the one of the application. */
    static ConnectionPool pool(int maxSize, List<String> executed) {
        PostgreSQLContainer postgres = SharedPostgres.instance();
        ConnectionFactoryOptions options = ConnectionFactoryOptions.parse(SharedPostgres.r2dbcUrl()).mutate()
                .option(ConnectionFactoryOptions.USER, postgres.getUsername())
                .option(ConnectionFactoryOptions.PASSWORD, postgres.getPassword())
                .option(Option.valueOf("schema"), "retrieval,public")
                .build();
        ConnectionFactory observed = ProxyConnectionFactory.builder(ConnectionFactories.get(options))
                .listener(new ProxyExecutionListener() {
                    @Override
                    public void beforeQuery(QueryExecutionInfo info) {
                        info.getQueries().stream().map(QueryInfo::getQuery).forEach(executed::add);
                    }
                })
                .build();
        return new ConnectionPool(ConnectionPoolConfiguration.builder(observed)
                .initialSize(0)
                .maxSize(maxSize)
                .maxAcquireTime(Duration.ofSeconds(10))
                .validationQuery("SELECT 1")
                .build());
    }

    static ConnectionPool pool(int maxSize) {
        return pool(maxSize, new CopyOnWriteArrayList<>());
    }

    static RetrievalHybridProperties branchTimeout(Duration timeout) {
        return new RetrievalHybridProperties(null, null, null, null, timeout, null, null);
    }

    static boolean isCode(Throwable error, ResponseCodeEnum code) {
        return error instanceof HelpdeskException failure && failure.getResponseCode() == code;
    }

    /** Holds an exclusive lock on a table until it is closed, so a search on it stays running. */
    static final class TableLock implements AutoCloseable {

        private final Connection connection;

        TableLock(String table) {
            PostgreSQLContainer postgres = SharedPostgres.instance();
            try {
                connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(),
                        postgres.getPassword());
                connection.setAutoCommit(false);
                try (Statement statement = connection.createStatement()) {
                    statement.execute("LOCK TABLE " + table + " IN ACCESS EXCLUSIVE MODE");
                }
            } catch (SQLException failure) {
                throw new IllegalStateException("Could not lock " + table, failure);
            }
        }

        @Override
        public void close() {
            try {
                connection.rollback();
                connection.close();
            } catch (SQLException failure) {
                throw new IllegalStateException("Could not release the lock", failure);
            }
        }
    }

    /** Statements of this database that are waiting for a lock while they read the chunks. */
    static int searchesWaitingForALock() {
        return SharedPostgres.jdbcTemplate().queryForObject("""
                SELECT count(*) FROM pg_stat_activity
                WHERE datname = current_database() AND pid <> pg_backend_pid() AND state = 'active'
                  AND wait_event_type = 'Lock' AND query LIKE '%retrieval.chunk%'
                """, Integer.class);
    }
}
