package com.shoplab.retrieval.infrastructure.out.persistence;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.web.reactive.function.server.RequestPredicates.GET;
import static org.springframework.web.reactive.function.server.RouterFunctions.route;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.shoplab.retrieval.application.port.out.CatalogClientPort;
import com.shoplab.retrieval.application.port.out.KnowledgeVectorSearchPort;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import com.shoplab.retrieval.support.DeterministicEmbeddingPort;
import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * What an operator sees of the reactive database and of the calls around it (specs/LAB-138, US5): every query is a
 * span without the values it was given, a call to {@code catalog-service} carries exactly one {@code traceparent},
 * and the {@code requestId} of a request is still in the logs after the R2DBC operators.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "management.tracing.sampling.probability=1.0",
        "shoplab.retrieval.catalog.max-retries=0",
        "shoplab.retrieval.embedding.auto-index=false"})
@Import(R2dbcObservabilityAndCorrelationIntegrationTests.Endpoints.class)
class R2dbcObservabilityAndCorrelationIntegrationTests extends ReactivePersistenceIntegrationTestBase {

    private static final String LOGGER = "com.shoplab.retrieval.observability.QueryEndpoint";
    private static final String BOUND_VALUE = "bound-value-that-must-not-be-traced";
    private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String TRACEPARENT = "00-" + TRACE_ID + "-00f067aa0ba902b7-01";
    private static final String CATALOG_PATH = "/api/catalog/products";

    @RegisterExtension
    static WireMockExtension catalog = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort().gzipDisabled(true)).build();

    @DynamicPropertySource
    static void catalogUrl(DynamicPropertyRegistry registry) {
        registry.add("shoplab.retrieval.catalog.base-url", catalog::baseUrl);
    }

    private final CapturingAppender logs = new CapturingAppender();

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private InMemorySpanExporter spans;

    @Autowired
    private DatabaseClient databaseClient;

    @Autowired
    private CatalogClientPort catalogClient;

    @Autowired
    private KnowledgeVectorSearchPort knowledgeSearch;

    @TestConfiguration
    static class Endpoints {

        @Bean
        RouterFunction<ServerResponse> queryRoute(DatabaseClient databaseClient) {
            return route(GET("/test/query"), request -> query(databaseClient)
                    .doOnNext(value -> LoggerFactory.getLogger(LOGGER)
                            .info("queried for {}", request.headers().firstHeader(RequestIdFilter.HEADER)))
                    .flatMap(value -> ServerResponse.ok().bodyValue(value)));
        }

        @Bean
        RouterFunction<ServerResponse> catalogRoute(CatalogClientPort catalogClient) {
            return route(GET("/test/catalog"), request -> catalogClient.fetchPage(0, 2)
                    .flatMap(page -> ServerResponse.ok().bodyValue("ok")));
        }

        @Bean
        InMemorySpanExporter inMemorySpanExporter() {
            return InMemorySpanExporter.create();
        }

        @Bean
        SpanProcessor inMemorySpanProcessor(InMemorySpanExporter exporter) {
            return SimpleSpanProcessor.create(exporter);
        }
    }

    /**
     * The tracing classes load their first time from the jar; if that happened on an event loop thread BlockHound would
     * (rightly) stop it and break the class for good. In production nothing is installed, and the allowances of the
     * detector stay exact, so the test loads them on its own thread, before the first request.
     */
    @BeforeAll
    static void loadTheTracingClassesOnThisThread(@Autowired Tracer tracer, @Autowired Propagator propagator) {
        tracer.startScopedSpan("warm-up").end();
        propagator.extract(Map.of(RequestIdFilter.TRACEPARENT_HEADER, TRACEPARENT), Map::get).start().end();
        propagator.inject(tracer.currentTraceContext().context(), new HashMap<String, String>(), Map::put);
    }

    @BeforeEach
    void captureLogs() {
        logs.start();
        ((Logger) LoggerFactory.getLogger(LOGGER)).addAppender(logs);
        spans.reset();
        catalog.resetAll();
    }

    @AfterEach
    void releaseLogs() {
        ((Logger) LoggerFactory.getLogger(LOGGER)).detachAppender(logs);
        logs.stop();
    }

    @Test
    void aQueryIsASpanOfTheRequestWithoutTheValuesItWasGiven() {
        call("request-traced").block(Duration.ofSeconds(10));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(spans.getFinishedSpanItems())
                .anyMatch(span -> mentionsTheQuery(span)));
        List<SpanData> finished = spans.getFinishedSpanItems();
        SpanData query = finished.stream().filter(R2dbcObservabilityAndCorrelationIntegrationTests::mentionsTheQuery)
                .findFirst().orElseThrow();
        assertThat(query.getName()).isEqualTo("query");
        assertThat(query.getAttributes().asMap().values()).anyMatch(value -> value.toString()
                .contains("SELECT CAST($1 AS text)"));
        assertThat(query.getTraceId()).as("the query is part of the trace of the request").isEqualTo(TRACE_ID);
        assertThat(finished).allSatisfy(span -> {
            assertThat(span.getAttributes().asMap().values()).noneMatch(value -> value.toString()
                    .contains(BOUND_VALUE));
            assertThat(span.getName()).doesNotContain(BOUND_VALUE);
        });
    }

    @Test
    void aSearchIsASpanWithoutTheValuesItWasGiven() {
        knowledgeSearch.search(DeterministicEmbeddingPort.vectorFor("traced"), BOUND_VALUE, 3)
                .block(Duration.ofSeconds(10));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(spans.getFinishedSpanItems())
                .anyMatch(span -> span.getAttributes().asMap().values().stream()
                        .anyMatch(value -> value.toString().contains("FROM retrieval.chunk"))));
        assertThat(spans.getFinishedSpanItems()).allSatisfy(span -> assertThat(span.getAttributes().asMap().values())
                .noneMatch(value -> value.toString().contains(BOUND_VALUE)));
    }

    private static boolean mentionsTheQuery(SpanData span) {
        return span.getAttributes().asMap().values().stream().anyMatch(value -> value.toString()
                        .contains("SELECT CAST"));
    }

    @Test
    void aCallToTheCatalogCarriesExactlyOneTraceparentOfTheTraceOfTheRequest() {
        catalog.stubFor(get(urlPathEqualTo(CATALOG_PATH)).willReturn(aResponse()
                .withHeader("Content-Type", "application/json")
                .withBody("{\"content\":[],\"page\":0,\"size\":2,\"totalElements\":0,\"totalPages\":0,"
                        + "\"last\":true}")));

        WebClient.create("http://localhost:" + port).get().uri("/test/catalog")
                .header(RequestIdFilter.HEADER, "req-catalog").header(RequestIdFilter.TRACEPARENT_HEADER, TRACEPARENT)
                .retrieve().bodyToMono(String.class).block(Duration.ofSeconds(10));

        var received = catalog.findAll(getRequestedFor(urlPathEqualTo(CATALOG_PATH)));
        assertThat(received).singleElement().satisfies(request -> {
            assertThat(request.getHeaders().getHeader(RequestIdFilter.TRACEPARENT_HEADER).values())
                    .as("traceparent headers received by catalog-service").singleElement()
                    .asString().contains(TRACE_ID);
            assertThat(request.getHeaders().getHeader(RequestIdFilter.HEADER).values()).containsExactly("req-catalog");
        });
    }

    @Test
    void theRequestIdIsStillInTheLogsAfterTheR2dbcOperators() {
        call("request-one").block(Duration.ofSeconds(10));

        assertThat(logs.events).singleElement().satisfies(event -> assertThat(event.getMDCPropertyMap())
                .containsEntry("requestId", "request-one"));
    }

    @Test
    void concurrentRequestsNeverShareARequestId() {
        Flux.range(0, 40).map(number -> "concurrent-" + number).flatMap(this::call, 40).then()
                .block(Duration.ofSeconds(30));

        assertThat(logs.events).hasSize(40).allSatisfy(event -> assertThat(event.getMDCPropertyMap())
                .containsEntry("requestId", String.valueOf(event.getArgumentArray()[0])));
    }

    private static Mono<String> query(DatabaseClient databaseClient) {
        return databaseClient.sql("SELECT CAST(:v AS text) AS v").bind("v", BOUND_VALUE)
                .map(row -> row.get("v", String.class)).one();
    }

    private Mono<String> call(String requestId) {
        return WebClient.create("http://localhost:" + port).get().uri("/test/query")
                .header(RequestIdFilter.HEADER, requestId)
                .header(RequestIdFilter.TRACEPARENT_HEADER, TRACEPARENT)
                .retrieve().bodyToMono(String.class);
    }

    /** Keeps each event with the MDC that its thread had when it was logged. */
    private static final class CapturingAppender extends AppenderBase<ILoggingEvent> {

        private final List<ILoggingEvent> events = new CopyOnWriteArrayList<>();

        @Override
        protected void append(ILoggingEvent event) {
            event.prepareForDeferredProcessing();
            events.add(event);
        }
    }
}
