package com.shoplab.retrieval.application.port.out;

import reactor.core.publisher.Mono;

/**
 * The turn to compute and store embeddings or catalog indexing, shared by every instance. It is a lease: its holder
 * renews it while it works, and it frees itself if the holder dies.
 */
public interface IndexingLockPort {

    String DEFAULT_LOCK_NAME = "embeddings";

    /** Takes the default embeddings turn and emits the token; empty when someone else holds it. Never waits. */
    default Mono<String> tryAcquire() {
        return tryAcquire(DEFAULT_LOCK_NAME);
    }

    /** Takes a named turn and emits the token that identifies this run; empty when someone else holds it. */
    Mono<String> tryAcquire(String lockName);

    /** Extends the default embeddings lease; emits false when the run no longer holds it. */
    default Mono<Boolean> renew(String owner) {
        return renew(DEFAULT_LOCK_NAME, owner);
    }

    /** Extends a named lease; emits false when the run no longer holds it. */
    Mono<Boolean> renew(String lockName, String owner);

    /** Frees the default embeddings turn if the run still holds it. */
    default Mono<Void> release(String owner) {
        return release(DEFAULT_LOCK_NAME, owner);
    }

    /** Frees a named turn if the run still holds it. */
    Mono<Void> release(String lockName, String owner);

    /** Whether a named lease currently exists and has not expired. */
    Mono<Boolean> isHeld(String lockName);
}
