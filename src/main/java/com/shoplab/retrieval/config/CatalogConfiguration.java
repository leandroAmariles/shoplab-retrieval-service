package com.shoplab.retrieval.config;

import com.shoplab.contracts.catalog.client.ProductsApi;
import com.shoplab.retrieval.domain.service.CatalogTextFormatter;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import java.io.IOException;
import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.support.WebClientAdapter;
import org.springframework.web.service.invoker.HttpServiceProxyFactory;
import org.yaml.snakeyaml.Yaml;
import reactor.core.publisher.Mono;

/** Configuration for catalog-service HTTP client and deterministic product text formatting. */
@Configuration
@EnableConfigurationProperties(CatalogProperties.class)
public class CatalogConfiguration {

    private static final String CATEGORY_DESCRIPTIONS_RESOURCE = "catalog-category-descriptions.yml";

    @Bean
    public ProductsApi catalogProductsApi(WebClient.Builder builder, CatalogProperties properties) {
        WebClient client = builder.clone()
                .baseUrl(properties.baseUrl())
                .filter(propagateCorrelationHeaders())
                .build();
        return HttpServiceProxyFactory.builderFor(WebClientAdapter.create(client)).build()
                .createClient(ProductsApi.class);
    }

    @Bean
    public CatalogTextFormatter catalogTextFormatter() {
        return new CatalogTextFormatter(loadCategoryDescriptions());
    }

    private static ExchangeFilterFunction propagateCorrelationHeaders() {
        return (request, next) -> Mono.deferContextual(context -> {
            ClientRequest.Builder outgoing = ClientRequest.from(request);
            context.<String>getOrEmpty(RequestIdFilter.MDC_KEY)
                    .ifPresent(requestId -> outgoing.header(RequestIdFilter.HEADER, requestId));
            context.<String>getOrEmpty(RequestIdFilter.TRACEPARENT_KEY)
                    .ifPresent(trace -> outgoing.header(RequestIdFilter.TRACEPARENT_HEADER, trace));
            return next.exchange(outgoing.build());
        });
    }

    private static Map<String, String> loadCategoryDescriptions() {
        ClassPathResource resource = new ClassPathResource(CATEGORY_DESCRIPTIONS_RESOURCE);
        try (InputStream stream = resource.getInputStream()) {
            Object loaded = new Yaml().load(stream);
            if (!(loaded instanceof Map<?, ?> rawMap)) {
                throw new IllegalStateException("Expected YAML map in " + CATEGORY_DESCRIPTIONS_RESOURCE);
            }
            Map<String, String> descriptions = new LinkedHashMap<>();
            rawMap.forEach((key, value) -> {
                if (key != null && value != null) {
                    descriptions.put(key.toString().trim(), value.toString().trim());
                }
            });
            return Map.copyOf(descriptions);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to load " + CATEGORY_DESCRIPTIONS_RESOURCE, ex);
        }
    }
}
