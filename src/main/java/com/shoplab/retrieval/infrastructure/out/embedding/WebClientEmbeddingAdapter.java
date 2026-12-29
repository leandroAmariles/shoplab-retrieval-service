package com.shoplab.retrieval.infrastructure.out.embedding;

import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.config.OpenAiEmbeddingClientProperties;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.infrastructure.out.embedding.dto.OpenAiEmbeddingData;
import com.shoplab.retrieval.infrastructure.out.embedding.dto.OpenAiEmbeddingRequest;
import com.shoplab.retrieval.infrastructure.out.embedding.dto.OpenAiEmbeddingResponse;
import com.shoplab.retrieval.infrastructure.out.embedding.dto.OpenAiErrorDetail;
import com.shoplab.retrieval.infrastructure.out.embedding.dto.OpenAiErrorEnvelope;
import com.shoplab.retrieval.shared.constants.GatewayHeaders;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import io.micrometer.tracing.Tracer;
import java.io.IOException;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.util.context.ContextView;

/**
 * Computes embeddings through the model gateway (an OpenAI-compatible API) with a {@code WebClient}, so a cancelled
 * search also cancels the call. The service asks for the logical model {@code embeddings}; the real model is the
 * gateway's business. Every vector is checked against the width of the column before it goes anywhere. Each call says
 * why it is made (the {@code user} of the call) and, when there is one, which chat request it belongs to, so the gateway
 * can attribute its cost (LAB-84).
 */
@Component
public class WebClientEmbeddingAdapter implements EmbeddingPort {

    private static final Logger LOG = LoggerFactory.getLogger(WebClientEmbeddingAdapter.class);
    private static final String BUDGET_EXCEEDED_TYPE = "budget_exceeded";
    /** A batch of 64 vectors of 1024 numbers is about 1 MiB of JSON; the default of WebClient is 256 KiB. */
    private static final int MAX_RESPONSE_BYTES = 16 * 1024 * 1024;
    private static final int SERVER_ERROR = 500;
    private static final int UNAUTHORIZED = 401;
    private static final int FORBIDDEN = 403;
    private static final int NOT_FOUND = 404;
    private static final int TOO_MANY_REQUESTS = 429;

    private final WebClient client;
    private final OpenAiEmbeddingClientProperties properties;
    private final String modelName;
    private final boolean forwardTraceparent;

    public WebClientEmbeddingAdapter(WebClient.Builder builder, OpenAiEmbeddingClientProperties properties,
            ObjectProvider<Tracer> tracers,
            @Value("${shoplab.retrieval.embedding.model-name:bge-m3}") String modelName) {
        this.properties = properties;
        this.modelName = modelName;
        // With tracing active the instrumented WebClient injects its own traceparent: forwarding the incoming one too
        // would put two on the same call.
        this.forwardTraceparent = tracers.getIfAvailable(() -> Tracer.NOOP) == Tracer.NOOP;
        this.client = builder.clone()
                .baseUrl(properties.baseUrl())
                .clientConnector(new ReactorClientHttpConnector(
                        HttpClient.create().responseTimeout(properties.timeout())))
                .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(MAX_RESPONSE_BYTES))
                .build();
    }

    @Override
    public Mono<List<float[]>> embed(List<String> texts, EmbeddingPurpose purpose) {
        if (texts.isEmpty()) {
            return Mono.just(List.of());
        }
        return Mono.deferContextual(context -> request(texts, purpose, context)
                        .timeout(properties.timeout())
                        .map(response -> validated(response, texts.size())))
                .switchIfEmpty(Mono.error(() -> failed("The gateway answered without a body")))
                .onErrorMap(error -> !(error instanceof HelpdeskException), WebClientEmbeddingAdapter::translate);
    }

    @Override
    public String modelName() {
        return modelName;
    }

    private Mono<OpenAiEmbeddingResponse> request(List<String> texts, EmbeddingPurpose purpose, ContextView context) {
        return client.post()
                .uri("/embeddings")
                .contentType(MediaType.APPLICATION_JSON)
                .headers(headers -> headers(headers, context))
                .bodyValue(new OpenAiEmbeddingRequest(properties.embedding().model(), texts, purpose.getUserValue()))
                .exchangeToMono(response -> response.statusCode().is2xxSuccessful()
                        ? response.bodyToMono(OpenAiEmbeddingResponse.class)
                        : rejected(response));
    }

    private void headers(HttpHeaders headers, ContextView context) {
        headers.setBearerAuth(properties.apiKey());
        context.<String>getOrEmpty(GatewayHeaders.REQUEST_ID_CONTEXT_KEY)
                .ifPresent(requestId -> headers.set(GatewayHeaders.REQUEST_ID_HEADER, requestId));
        if (forwardTraceparent) {
            context.<String>getOrEmpty(RequestIdFilter.TRACEPARENT_KEY)
                    .ifPresent(trace -> headers.set(RequestIdFilter.TRACEPARENT_HEADER, trace));
        }
    }

    /**
     * An exhausted budget is its own error; the rest is "unavailable" when the gateway is down or rejects the call, and
     * "failed" otherwise. Only the status, type and code of the error are logged, never its text, which may quote the
     * input.
     */
    private static Mono<OpenAiEmbeddingResponse> rejected(ClientResponse response) {
        int status = response.statusCode().value();
        return response.bodyToMono(OpenAiErrorEnvelope.class)
                .onErrorResume(unreadable -> Mono.empty())
                .map(envelope -> Objects.requireNonNullElse(envelope.error(), new OpenAiErrorDetail(null, null)))
                .defaultIfEmpty(new OpenAiErrorDetail(null, null))
                .flatMap(error -> {
                    String type = Objects.toString(error.type(), "");
                    LOG.warn("The model gateway rejected the embeddings request: status={}, type={}, code={}",
                            status, type, Objects.toString(error.code(), ""));
                    ResponseCodeEnum code = BUDGET_EXCEEDED_TYPE.equals(type)
                            ? ResponseCodeEnum.EMBEDDING_BUDGET_EXCEEDED : codeOf(status);
                    return Mono.error(ExceptionUtil.technical(code,
                            new IllegalStateException("The model gateway answered " + status)));
                });
    }

    private static ResponseCodeEnum codeOf(int status) {
        boolean unavailable = status >= SERVER_ERROR || status == UNAUTHORIZED || status == FORBIDDEN
                || status == NOT_FOUND || status == TOO_MANY_REQUESTS;
        return unavailable ? ResponseCodeEnum.EMBEDDING_SERVICE_UNAVAILABLE : ResponseCodeEnum.EMBEDDING_SERVICE_FAILED;
    }

    private static List<float[]> validated(OpenAiEmbeddingResponse response, int expected) {
        List<OpenAiEmbeddingData> data = response.data();
        if (data == null || data.size() != expected) {
            throw failed("The model returned " + (data == null ? 0 : data.size()) + " vectors for " + expected
                    + " texts");
        }
        List<float[]> vectors = data.stream()
                .sorted(Comparator.comparingInt(item -> item.index() == null ? 0 : item.index()))
                .map(item -> {
                    float[] vector = item.embedding();
                    if (vector == null || vector.length != RetrievalConstants.EMBEDDING_DIMENSIONS) {
                        throw ExceptionUtil.technical(ResponseCodeEnum.EMBEDDING_DIMENSION_MISMATCH,
                                new IllegalStateException("Expected " + RetrievalConstants.EMBEDDING_DIMENSIONS
                                        + " values but the model returned " + (vector == null ? 0 : vector.length)));
                    }
                    return vector;
                })
                .toList();
        return vectors;
    }

    private static HelpdeskException failed(String reason) {
        return ExceptionUtil.technical(ResponseCodeEnum.EMBEDDING_SERVICE_FAILED, new IllegalStateException(reason));
    }

    private static HelpdeskException translate(Throwable error) {
        return ExceptionUtil.technical(isUnavailable(error) ? ResponseCodeEnum.EMBEDDING_SERVICE_UNAVAILABLE
                : ResponseCodeEnum.EMBEDDING_SERVICE_FAILED, error);
    }

    private static boolean isUnavailable(Throwable error) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = error; cause != null && visited.add(cause); cause = cause.getCause()) {
            if (cause instanceof WebClientRequestException || cause instanceof IOException
                    || cause instanceof TimeoutException
                    || cause instanceof io.netty.handler.timeout.TimeoutException) {
                return true;
            }
        }
        return false;
    }
}
