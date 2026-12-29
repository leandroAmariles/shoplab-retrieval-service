package com.shoplab.retrieval.infrastructure.out.persistence;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import reactor.core.publisher.Mono;

/**
 * Starts a query only when the consumer asks for its result.
 *
 * <p>{@code concatMap} subscribes the next inner publisher as soon as the previous one ends, even if the consumer has
 * not asked for more. A database call subscribed that way takes its connection from the pool at once and, since a
 * {@code collectList} only requests its rows when it is asked for its value, keeps it idle for as long as the consumer
 * takes (for example, while the embedding model works on the previous document).
 */
final class R2dbcDemand {

    private R2dbcDemand() {
    }

    /**
     * The {@code Mono} of {@code source} is not subscribed until the first request arrives; it ends with this one. It
     * is subscribed once, however many requests follow, and it sees the Reactor context of the subscriber, so the
     * trace, the observation and the request id of the caller reach the query.
     */
    static <T> Mono<T> onDemand(Supplier<Mono<T>> source) {
        return Mono.create(sink -> {
            AtomicBoolean started = new AtomicBoolean();
            sink.onRequest(requested -> {
                if (started.compareAndSet(false, true)) {
                    // singleOptional: the end of a source that already emitted must not complete the sink empty
                    sink.onDispose(source.get()
                            .contextWrite(sink.contextView())
                            .singleOptional()
                            .subscribe(value -> value.ifPresentOrElse(sink::success, sink::success), sink::error));
                }
            });
        });
    }
}
