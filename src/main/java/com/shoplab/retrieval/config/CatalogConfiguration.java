package com.shoplab.retrieval.config;

import com.shoplab.contracts.catalog.client.ProductsApi;
import com.shoplab.retrieval.domain.service.CatalogTextFormatter;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import io.micrometer.tracing.Tracer;
import java.io.IOException;
import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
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

    /**
     * The client of catalog-service. With tracing active, the instrumented {@code WebClient} injects the
     * {@code traceparent} of its own span, a child of the one of the request, so it is the only one sent: forwarding
     * the incoming one as well would put two on the same call.
     */
    @Bean
    public ProductsApi catalogProductsApi(WebClient.Builder builder, CatalogProperties properties,
            ObjectProvider<Tracer> tracers) {
        // A tracer is what injects the traceparent; a registry alone (tracing switched off) injects nothing.
        boolean traced = tracers.getIfAvailable(() -> Tracer.NOOP) != Tracer.NOOP;
        return createClient(builder, properties, !traced);
    }

    /** Without tracing, the incoming {@code traceparent} is forwarded as it came. */
    public ProductsApi catalogProductsApi(WebClient.Builder builder, CatalogProperties properties) {
        return createClient(builder, properties, true);
    }

    private static ProductsApi createClient(WebClient.Builder builder, CatalogProperties properties,
            boolean forwardTraceparent) {
        WebClient client = builder.clone()
                .baseUrl(properties.baseUrl())
                .filter(propagateCorrelationHeaders(forwardTraceparent))
                .build();
        return HttpServiceProxyFactory.builderFor(WebClientAdapter.create(client)).build()
                .createClient(ProductsApi.class);
    }

    @Bean
    public CatalogTextFormatter catalogTextFormatter() {
        return new CatalogTextFormatter(loadCategoryDescriptions());
    }

    private static ExchangeFilterFunction propagateCorrelationHeaders(boolean forwardTraceparent) {
        return (request, next) -> Mono.deferContextual(context -> {
            ClientRequest.Builder outgoing = ClientRequest.from(request);
            context.<String>getOrEmpty(RequestIdFilter.MDC_KEY)
                    .ifPresent(requestId -> outgoing.header(RequestIdFilter.HEADER, requestId));
            if (forwardTraceparent) {
                context.<String>getOrEmpty(RequestIdFilter.TRACEPARENT_KEY)
                        .ifPresent(trace -> outgoing.header(RequestIdFilter.TRACEPARENT_HEADER, trace));
            }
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
