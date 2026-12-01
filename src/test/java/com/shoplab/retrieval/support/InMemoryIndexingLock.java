package com.shoplab.retrieval.support;

import com.shoplab.retrieval.application.port.out.IndexingLockPort;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import reactor.core.publisher.Mono;

/** The lock for the tests of the use cases: same rules as the database one, without expiry. */
public class InMemoryIndexingLock implements IndexingLockPort {

    private final Map<String, String> owners = new ConcurrentHashMap<>();

    /** Takes the default lock as another run would. */
    public void takenByAnotherRun() {
        takenByAnotherRun(DEFAULT_LOCK_NAME);
    }

    /** Takes a named lock as another run would. */
    public void takenByAnotherRun(String lockName) {
        owners.put(lockName, "another-run");
    }

    public boolean isFree() {
        return isFree(DEFAULT_LOCK_NAME);
    }

    public boolean isFree(String lockName) {
        return !owners.containsKey(lockName);
    }

    @Override
    public Mono<String> tryAcquire(String lockName) {
        return Mono.defer(() -> {
            String candidate = UUID.randomUUID().toString();
            String previous = owners.putIfAbsent(lockName, candidate);
            if (previous != null) {
                return Mono.empty();
            }
            return Mono.just(candidate);
        });
    }

    @Override
    public Mono<Boolean> renew(String lockName, String holder) {
        return Mono.fromSupplier(() -> holder != null && holder.equals(owners.get(lockName)));
    }

    @Override
    public Mono<Void> release(String lockName, String holder) {
        return Mono.fromRunnable(() -> {
            if (holder != null) {
                owners.remove(lockName, holder);
            }
        });
    }

    @Override
    public Mono<Boolean> isHeld(String lockName) {
        return Mono.fromSupplier(() -> owners.containsKey(lockName));
    }
}
