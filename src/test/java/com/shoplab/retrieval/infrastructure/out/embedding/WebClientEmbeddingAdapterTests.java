package com.shoplab.retrieval.infrastructure.out.embedding;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.shoplab.retrieval.config.OpenAiEmbeddingClientProperties;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.shared.constants.GatewayHeaders;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import io.micrometer.tracing.Tracer;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.test.StepVerifier;

/** The reactive client of the gateway against WireMock, with BlockHound active (specs/LAB-139, FR-008). */
class WebClientEmbeddingAdapterTests {

    private static final List<String> TEXTS = List.of("uno", "dos");
    private static final String SECRET = "texto-secreto-123";
    private static final String PATH = "/v1/embeddings";
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @RegisterExtension
    static WireMockExtension gateway = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort().gzipDisabled(true)).build();

    private static WebClientEmbeddingAdapter adapter(String baseUrl, Duration timeout, Tracer tracer) {
        StaticListableBeanFactory beans = new StaticListableBeanFactory();
        if (tracer != null) {
            beans.addBean("tracer", tracer);
        }
        return new WebClientEmbeddingAdapter(WebClient.builder(),
                new OpenAiEmbeddingClientProperties(baseUrl, "sk-test", timeout,
                        new OpenAiEmbeddingClientProperties.Embedding("embeddings")),
                beans.getBeanProvider(Tracer.class), "bge-m3");
    }

    private static WebClientEmbeddingAdapter adapter() {
        return adapter(gateway.baseUrl() + "/v1", TIMEOUT, null);
    }

    private static String vector(int size, int marker) {
        Random random = new Random(marker);
        return IntStream.range(0, size)
                .mapToObj(position -> position == 0 ? String.valueOf(marker)
                        : String.valueOf(random.nextFloat() - 0.5f))
                .collect(Collectors.joining(",", "[", "]"));
    }

    private static String entry(int index, int size) {
        return "{\"object\":\"embedding\",\"index\":" + index + ",\"embedding\":" + vector(size, index) + "}";
    }

    private static void answer(ResponseDefinitionBuilder response) {
        gateway.stubFor(post(urlPathEqualTo(PATH)).willReturn(response));
    }

    private static void answerData(String... entries) {
        answer(aResponse().withHeader("Content-Type", "application/json").withBody("{\"object\":\"list\","
                + "\"model\":\"embeddings\",\"data\":[" + String.join(",", entries) + "],"
                + "\"usage\":{\"prompt_tokens\":1,\"total_tokens\":1}}"));
    }

    private static void verifyFails(Mono<?> call, ResponseCodeEnum code) {
        StepVerifier.create(call)
                .expectErrorSatisfies(error -> assertThat(((HelpdeskException) error).getResponseCode())
                        .isEqualTo(code))
                .verify(TIMEOUT);
    }

    @Test
    void returnsOneVectorPerTextInTheOrderOfTheTexts() {
        answerData(entry(1, 1024), entry(0, 1024));

        StepVerifier.create(adapter().embed(TEXTS, EmbeddingPurpose.DOCUMENT_INDEX))
                .assertNext(vectors -> assertThat(vectors).extracting(values -> values[0]).containsExactly(0f, 1f))
                .expectComplete().verify(TIMEOUT);
    }

    @Test
    void readsABatchOf64VectorsThatExceedsTheDefaultBuffer() {
        String[] entries = IntStream.range(0, 64).mapToObj(index -> entry(index, 1024)).toArray(String[]::new);
        assertThat(String.join(",", entries).length()).isGreaterThan(512 * 1024);
        answerData(entries);

        StepVerifier.create(adapter().embed(java.util.Collections.nCopies(64, "producto"),
                        EmbeddingPurpose.DOCUMENT_INDEX))
                .assertNext(vectors -> assertThat(vectors).hasSize(64)
                        .allSatisfy(values -> assertThat(values).hasSize(1024)))
                .expectComplete().verify(TIMEOUT);
    }

    @Test
    void sendsTheContractOfTheGatewayWithTheIdAndTheTraceOfTheRequest() {
        answerData(entry(0, 1024), entry(1, 1024));

        adapter().embed(TEXTS, EmbeddingPurpose.SEARCH_QUERY)
                .contextWrite(context -> context.put(GatewayHeaders.REQUEST_ID_CONTEXT_KEY, "req-42")
                        .put(RequestIdFilter.TRACEPARENT_KEY, "00-abc-def-01"))
                .block(TIMEOUT);

        gateway.verify(postRequestedFor(urlPathEqualTo(PATH))
                .withHeader("Authorization", equalTo("Bearer sk-test"))
                .withHeader("Content-Type", equalTo("application/json"))
                .withHeader(GatewayHeaders.REQUEST_ID_HEADER, equalTo("req-42"))
                .withHeader("traceparent", equalTo("00-abc-def-01"))
                .withRequestBody(equalToJson("{\"model\":\"embeddings\",\"input\":[\"uno\",\"dos\"],"
                        + "\"user\":\"purpose:search-query\"}")));
    }

    @Test
    void withTracingActiveTheIncomingTraceparentIsNotForwarded() {
        answerData(entry(0, 1024));

        adapter(gateway.baseUrl() + "/v1", TIMEOUT, mock(Tracer.class))
                .embed(List.of("uno"), EmbeddingPurpose.SEARCH_QUERY)
                .contextWrite(context -> context.put(RequestIdFilter.TRACEPARENT_KEY, "00-abc-def-01"))
                .block(TIMEOUT);

        assertThat(gateway.getAllServeEvents().getFirst().getRequest().containsHeader("traceparent")).isFalse();
    }

    @Test
    void knowsTheNameOfTheRealModelAndDoesNotCallWithoutTexts() {
        assertThat(adapter().modelName()).isEqualTo("bge-m3");
        StepVerifier.create(adapter().embed(List.of(), EmbeddingPurpose.DOCUMENT_INDEX)).expectNext(List.of())
                .expectComplete().verify(TIMEOUT);
        assertThat(gateway.getAllServeEvents()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"401, EMBEDDING_SERVICE_UNAVAILABLE", "403, EMBEDDING_SERVICE_UNAVAILABLE",
        "404, EMBEDDING_SERVICE_UNAVAILABLE", "429, EMBEDDING_SERVICE_UNAVAILABLE",
        "500, EMBEDDING_SERVICE_UNAVAILABLE", "503, EMBEDDING_SERVICE_UNAVAILABLE",
        "400, EMBEDDING_SERVICE_FAILED", "422, EMBEDDING_SERVICE_FAILED"})
    void translatesTheStatusOfTheGateway(int status, ResponseCodeEnum code) {
        answer(aResponse().withStatus(status).withHeader("Content-Type", "application/json")
                .withBody("{\"error\":{\"message\":\"x\",\"type\":\"some_error\",\"code\":" + status + "}}"));

        verifyFails(adapter().embed(TEXTS, EmbeddingPurpose.SEARCH_QUERY), code);
    }

    @Test
    void anErrorPageWithoutJsonIsTranslatedByItsStatus() {
        answer(aResponse().withStatus(502).withHeader("Content-Type", "text/html").withBody("<html>bad</html>"));

        verifyFails(adapter().embed(TEXTS, EmbeddingPurpose.SEARCH_QUERY),
                ResponseCodeEnum.EMBEDDING_SERVICE_UNAVAILABLE);
    }

    @Test
    void anExhaustedBudgetIsItsOwnErrorAndTheLogKeepsNoTextOfTheGateway() {
        answer(aResponse().withStatus(422).withHeader("Content-Type", "application/json")
                .withBody("{\"error\":{\"message\":\"" + SECRET + "\",\"type\":\"budget_exceeded\","
                        + "\"code\":\"422\"}}"));
        Logger logger = (Logger) LoggerFactory.getLogger(WebClientEmbeddingAdapter.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            StepVerifier.create(adapter().embed(List.of(SECRET), EmbeddingPurpose.SEARCH_QUERY))
                    .expectErrorSatisfies(error -> {
                        assertThat(((HelpdeskException) error).getResponseCode())
                                .isEqualTo(ResponseCodeEnum.EMBEDDING_BUDGET_EXCEEDED);
                        assertThat(error).hasStackTraceContaining("answered 422");
                        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
                            assertThat(String.valueOf(cause.getMessage())).doesNotContain(SECRET);
                        }
                    })
                    .verify(TIMEOUT);
        } finally {
            logger.detachAppender(appender);
        }
        assertThat(appender.list).singleElement().satisfies(event -> assertThat(event.getFormattedMessage())
                .contains("status=422", "type=budget_exceeded", "code=422").doesNotContain(SECRET));
    }

    @Test
    void aVectorOfAnotherSizeIsASizeMismatch() {
        answerData(entry(0, 1024), entry(1, 768));

        verifyFails(adapter().embed(TEXTS, EmbeddingPurpose.DOCUMENT_INDEX),
                ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH);
    }

    @Test
    void aWrongNumberOfVectorsOrAnUnreadableAnswerIsAFailureOfTheModel() {
        answerData(entry(0, 1024));
        verifyFails(adapter().embed(TEXTS, EmbeddingPurpose.DOCUMENT_INDEX), ResponseCodeEnum.EMBEDDING_SERVICE_FAILED);
        answer(aResponse().withHeader("Content-Type", "application/json").withBody("{\"object\":\"list\"}"));
        verifyFails(adapter().embed(TEXTS, EmbeddingPurpose.DOCUMENT_INDEX), ResponseCodeEnum.EMBEDDING_SERVICE_FAILED);
        answer(aResponse().withHeader("Content-Type", "application/json").withBody("{not json"));
        verifyFails(adapter().embed(TEXTS, EmbeddingPurpose.DOCUMENT_INDEX), ResponseCodeEnum.EMBEDDING_SERVICE_FAILED);
        answer(aResponse().withStatus(200));
        verifyFails(adapter().embed(TEXTS, EmbeddingPurpose.DOCUMENT_INDEX), ResponseCodeEnum.EMBEDDING_SERVICE_FAILED);
    }

    @Test
    void aGatewayThatCannotBeReachedIsUnavailable() {
        verifyFails(adapter("http://127.0.0.1:1/v1", TIMEOUT, null).embed(TEXTS, EmbeddingPurpose.SEARCH_QUERY),
                ResponseCodeEnum.EMBEDDING_SERVICE_UNAVAILABLE);
    }

    @Test
    void theTimeoutBoundsTheWholeCallNotOnlyTheFirstByte() {
        answer(aResponse().withHeader("Content-Type", "application/json").withBody("{\"data\":[]}")
                .withChunkedDribbleDelay(10, 10_000));

        verifyFails(adapter(gateway.baseUrl() + "/v1", Duration.ofMillis(500), null)
                .embed(TEXTS, EmbeddingPurpose.SEARCH_QUERY), ResponseCodeEnum.EMBEDDING_SERVICE_UNAVAILABLE);
    }

    @Test
    void cancellingClosesTheCallInFlight() {
        AtomicBoolean received = new AtomicBoolean();
        AtomicBoolean closed = new AtomicBoolean();
        DisposableServer slow = HttpServer.create().port(0).handle((request, response) -> {
            request.withConnection(connection -> connection.onDispose(() -> closed.set(true)));
            received.set(true);
            return Mono.never();
        }).bindNow();
        try {
            Disposable call = adapter("http://localhost:" + slow.port() + "/v1", TIMEOUT, null)
                    .embed(TEXTS, EmbeddingPurpose.SEARCH_QUERY).subscribe();
            await().atMost(TIMEOUT).untilTrue(received);

            call.dispose();

            await().atMost(Duration.ofSeconds(5)).untilTrue(closed);
        } finally {
            slow.disposeNow();
        }
    }
}
