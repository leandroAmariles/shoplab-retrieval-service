package com.shoplab.retrieval.support;

import io.r2dbc.spi.Option;
import org.springframework.boot.r2dbc.autoconfigure.ConnectionFactoryOptionsBuilderCustomizer;
import org.springframework.boot.r2dbc.autoconfigure.R2dbcProperties;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

/**
 * Keeps {@code spring.r2dbc.properties} (the {@code search_path} of the service) when the connection comes from a
 * {@code @ServiceConnection}: that connection only brings host, port, database and credentials, and replaces the
 * details that would have copied the properties (LAB-135).
 *
 * <p>It declares no {@code Startable} bean on purpose: Spring Boot stops every one of them when a context is destroyed,
 * and the container is shared by all the contexts of the test JVM.
 */
@TestConfiguration(proxyBeanMethods = false)
public class TestDatabaseConfiguration {

    @Bean
    ConnectionFactoryOptionsBuilderCustomizer r2dbcPropertiesCustomizer(R2dbcProperties properties) {
        return builder -> properties.getProperties()
                .forEach((name, value) -> builder.option(Option.valueOf(name), value));
    }
}
