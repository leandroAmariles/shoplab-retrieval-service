package com.shoplab.retrieval.shared.config;

import com.shoplab.retrieval.shared.infrastructure.out.database.ModuleSchema;
import com.shoplab.retrieval.shared.infrastructure.out.database.ModuleSchemaMigrator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * The database is mandatory: the schemas of all modules are migrated while the context starts, and a failure stops
 * the application. Beans that read or write data must declare {@code @DependsOn("moduleSchemaMigrator")} so they never
 * see a schema that is not ready.
 *
 * <p>Flyway migrates over JDBC with a private {@code DataSource} without a pool, which opens a connection per use and is
 * not a bean: in {@code r2dbc} mode the application has no {@code DataSource} at all. The pooled one the JDBC adapters
 * need lives in {@code JdbcPersistenceConfig} (ADR-0041, specs/LAB-139). Tests that connect through
 * {@code @ServiceConnection} bring their own {@code JdbcConnectionDetails}; in production there is none and the
 * {@code spring.datasource.*} properties are used.
 */
@Configuration
@EnableConfigurationProperties(DataSourceProperties.class)
public class DatabaseConfig {

    /** Migrates inside the method (not with {@code initMethod}) so the {@code DataSource} never leaves it. */
    @Bean
    public ModuleSchemaMigrator moduleSchemaMigrator(ObjectProvider<ModuleSchema> schemas,
            DataSourceProperties properties, ObjectProvider<JdbcConnectionDetails> connectionDetails) {
        JdbcConnectionDetails details = connectionDetails.getIfAvailable();
        DriverManagerDataSource dataSource = details == null
                ? new DriverManagerDataSource(properties.determineUrl(), properties.determineUsername(),
                        properties.determinePassword())
                : new DriverManagerDataSource(details.getJdbcUrl(), details.getUsername(), details.getPassword());
        ModuleSchemaMigrator migrator = new ModuleSchemaMigrator(schemas.orderedStream().toList(), dataSource);
        migrator.migrate();
        return migrator;
    }
}
