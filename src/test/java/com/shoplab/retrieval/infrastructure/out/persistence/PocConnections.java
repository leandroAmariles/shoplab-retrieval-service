package com.shoplab.retrieval.infrastructure.out.persistence;

import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.postgresql.PostgresqlConnectionConfiguration;
import io.r2dbc.postgresql.PostgresqlConnectionFactory;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The two ways of reaching the same database, for the LAB-133 proof of concept. No R2DBC {@code schema} option is set:
 * the {@code vector} type and its operators live in {@code public} (research D-4).
 */
final class PocConnections implements AutoCloseable {

    private final ConnectionPool pool;
    private final DatabaseClient client;
    private final TransactionalOperator transaction;
    private final DataSource dataSource;

    private PocConnections(Target target, Map<String, String> sessionOptions, int poolSize) {
        PostgresqlConnectionFactory factory = new PostgresqlConnectionFactory(PostgresqlConnectionConfiguration
                .builder()
                .host(target.host())
                .port(target.port())
                .database(target.database())
                .username(target.user())
                .password(target.password())
                .options(sessionOptions)
                .build());
        this.pool = new ConnectionPool(ConnectionPoolConfiguration.builder(factory)
                .initialSize(0)
                .maxSize(poolSize)
                .build());
        this.client = DatabaseClient.create(pool);
        this.transaction = TransactionalOperator.create(new R2dbcTransactionManager(pool));
        this.dataSource = jdbcDataSource(target, sessionOptions);
    }

    static PocConnections open(Target target, Map<String, String> sessionOptions, int poolSize) {
        return new PocConnections(target, sessionOptions, poolSize);
    }

    ConnectionPool pool() {
        return pool;
    }

    DatabaseClient client() {
        return client;
    }

    TransactionalOperator transaction() {
        return transaction;
    }

    JdbcTemplate jdbc() {
        return new JdbcTemplate(dataSource);
    }

    TransactionTemplate jdbcTransaction() {
        return new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    @Override
    public void close() {
        pool.dispose();
    }

    private static DataSource jdbcDataSource(Target target, Map<String, String> sessionOptions) {
        DriverManagerDataSource source = new DriverManagerDataSource(
                "jdbc:postgresql://" + target.host() + ":" + target.port() + "/" + target.database(),
                target.user(), target.password());
        if (!sessionOptions.isEmpty()) {
            Properties properties = new Properties();
            properties.setProperty("options", sessionOptions.entrySet().stream()
                    .map(option -> "-c " + option.getKey() + "=" + option.getValue())
                    .collect(Collectors.joining(" ")));
            source.setConnectionProperties(properties);
        }
        return source;
    }

    /** Where the database is; the password never has a default. */
    record Target(String host, int port, String database, String user, String password) {
    }
}
