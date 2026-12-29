package com.shoplab.retrieval.shared.config;

import com.shoplab.retrieval.shared.infrastructure.out.database.ModuleSchema;
import com.shoplab.retrieval.shared.infrastructure.out.database.ModuleSchemaMigrator;
import com.zaxxer.hikari.HikariDataSource;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The database is mandatory: the schemas of all modules are migrated while the context starts, and a failure stops
 * the application. Beans that read or write data must declare {@code @DependsOn("moduleSchemaMigrator")} so they never
 * see a schema that is not ready.
 *
 * <p>The service reads and writes over R2DBC, and keeps JDBC for Flyway and for the legacy adapters of
 * {@code ..persistence.jdbc..} (rollback mode and search, until LAB-139). A {@code ConnectionFactory} switches off
 * Spring Boot's {@code DataSourceAutoConfiguration}, which is also what registers {@code DataSourceProperties} and the
 * JDBC connection details, so this class declares everything JDBC itself. Tests that connect through
 * {@code @ServiceConnection} bring their own {@code JdbcConnectionDetails}; in production there is none and the
 * {@code spring.datasource.*} properties are used. The {@code TransactionalOperator} of the R2DBC adapters and the
 * {@code R2dbcTransactionManager} stay in the hands of the auto-configuration.
 */
@Configuration
@EnableConfigurationProperties(DataSourceProperties.class)
public class DatabaseConfig {

    @Bean
    @ConfigurationProperties("spring.datasource.hikari")
    public HikariDataSource dataSource(DataSourceProperties properties,
            ObjectProvider<JdbcConnectionDetails> connectionDetails) {
        JdbcConnectionDetails details = connectionDetails.getIfAvailable(() -> new PropertiesDetails(properties));
        return DataSourceBuilder.create()
                .type(HikariDataSource.class)
                .url(details.getJdbcUrl())
                .username(details.getUsername())
                .password(details.getPassword())
                .driverClassName(details.getDriverClassName())
                .build();
    }

    @Bean
    public JdbcTemplate jdbcTemplate(DataSource dataSource) {
        return new JdbcTemplate(dataSource);
    }

    @Bean
    public DataSourceTransactionManager transactionManager(DataSource dataSource) {
        return new DataSourceTransactionManager(dataSource);
    }

    @Bean
    public TransactionTemplate transactionTemplate(DataSourceTransactionManager transactionManager) {
        return new TransactionTemplate(transactionManager);
    }

    @Bean(initMethod = "migrate")
    public ModuleSchemaMigrator moduleSchemaMigrator(ObjectProvider<ModuleSchema> schemas, DataSource dataSource) {
        return new ModuleSchemaMigrator(schemas.orderedStream().toList(), dataSource);
    }

    /** The connection of production: what {@code spring.datasource.*} says. */
    private record PropertiesDetails(DataSourceProperties properties) implements JdbcConnectionDetails {

        @Override
        public String getUsername() {
            return properties.determineUsername();
        }

        @Override
        public String getPassword() {
            return properties.determinePassword();
        }

        @Override
        public String getJdbcUrl() {
            return properties.determineUrl();
        }

        @Override
        public String getDriverClassName() {
            return properties.determineDriverClassName();
        }
    }
}
