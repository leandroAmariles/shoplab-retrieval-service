package com.shoplab.retrieval.infrastructure.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

class R2dbcDemandTests {

    private static final String KEY = "requestId";

    @Test
    void theQueryIsNotSubscribedUntilTheConsumerAsksForIt() {
        AtomicInteger subscriptions = new AtomicInteger();
        Mono<String> lazy = R2dbcDemand.onDemand(() -> Mono.defer(() -> {
            subscriptions.incrementAndGet();
            return Mono.just("rows");
        }));

        StepVerifier.create(lazy, 0)
                .expectSubscription()
                .expectNoEvent(Duration.ofMillis(200))
                .then(() -> assertThat(subscriptions).hasValue(0))
                .thenRequest(1)
                .expectNext("rows")
                .verifyComplete();

        assertThat(subscriptions).hasValue(1);
    }

    @Test
    void theQuerySeesTheContextOfTheSubscriber() {
        Mono<Object> contextual = R2dbcDemand.onDemand(
                () -> Mono.deferContextual(context -> Mono.just(context.get(KEY))));

        StepVerifier.create(contextual.contextWrite(Context.of(KEY, "req-42")))
                .expectNext("req-42")
                .verifyComplete();
    }

    @Test
    void severalRequestsStartASingleQuery() {
        AtomicInteger subscriptions = new AtomicInteger();
        Mono<String> slow = R2dbcDemand.onDemand(() -> Mono.defer(() -> {
            subscriptions.incrementAndGet();
            return Mono.delay(Duration.ofMillis(300)).thenReturn("rows");
        }));

        StepVerifier.create(slow, 1)
                .thenRequest(Long.MAX_VALUE)
                .thenRequest(1)
                .expectNext("rows")
                .verifyComplete();

        assertThat(subscriptions).hasValue(1);
    }

    @Test
    void anErrorOfTheQueryReachesTheConsumer() {
        Mono<String> failing = R2dbcDemand.onDemand(() -> Mono.error(new IllegalStateException("down")));

        StepVerifier.create(failing)
                .expectErrorMessage("down")
                .verify();
    }

    @Test
    void cancellingBeforeTheQueryEndsCancelsTheQuery() {
        AtomicInteger cancelled = new AtomicInteger();
        Mono<String> slow = R2dbcDemand.onDemand(() -> Mono.delay(Duration.ofSeconds(30))
                .thenReturn("rows")
                .doOnCancel(cancelled::incrementAndGet));

        StepVerifier.create(slow)
                .thenAwait(Duration.ofMillis(100))
                .thenCancel()
                .verify();

        assertThat(cancelled).hasValue(1);
    }
}
