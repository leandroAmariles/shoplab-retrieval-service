package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.application.port.out.IndexingLockPort;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.DependsOn;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * The lease in {@code retrieval.indexing_lock}, over R2DBC. Each operation is one short statement, and every time is
 * computed by the database clock (ADR-0033), never by this instance. On an orderly shutdown the instance frees what it
 * holds, without blocking, so its replacement does not have to wait for the lease to expire; if that fails, the lease
 * expires by itself. Active unless {@code shoplab.persistence.mode=jdbc}.
 */
@Component
@DependsOn("moduleSchemaMigrator")
@ConditionalOnProperty(name = "shoplab.persistence.mode", havingValue = "r2dbc", matchIfMissing = true)
public class R2dbcIndexingLockAdapter implements IndexingLockPort, SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(R2dbcIndexingLockAdapter.class);

    /** {@code CatalogProperties.lockTtl} is not wired: the lease stays the 90 seconds it has always had. */
    private static final Duration DEFAULT_LEASE = Duration.ofSeconds(90);
    private static final Duration STOP_TIMEOUT = Duration.ofSeconds(5);

    /** After the web server (which stops at {@code Integer.MAX_VALUE}) and before the pool of connections closes. */
    private static final int PHASE = Integer.MAX_VALUE - 100;

    private static final String ACQUIRE = """
            INSERT INTO retrieval.indexing_lock AS held (name, owner, locked_until)
            VALUES ($1, $2, now() + make_interval(secs => $3))
            ON CONFLICT (name) DO UPDATE SET owner = excluded.owner, locked_until = excluded.locked_until
            WHERE held.locked_until < now()
            """;
    private static final String RENEW = """
            UPDATE retrieval.indexing_lock SET locked_until = now() + make_interval(secs => $1)
            WHERE name = $2 AND owner = $3
            """;
    private static final String RELEASE = "DELETE FROM retrieval.indexing_lock WHERE name = $1 AND owner = $2";
    private static final String IS_HELD = """
            SELECT EXISTS (SELECT 1 FROM retrieval.indexing_lock WHERE name = $1 AND locked_until >= now()) AS held
            """;

    private final DatabaseClient databaseClient;
    private final double leaseSeconds;
    private final Set<HeldLock> held = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean running = new AtomicBoolean();

    @Autowired
    public R2dbcIndexingLockAdapter(DatabaseClient databaseClient) {
        this(databaseClient, DEFAULT_LEASE);
    }

    public R2dbcIndexingLockAdapter(DatabaseClient databaseClient, Duration lease) {
        this.databaseClient = databaseClient;
        this.leaseSeconds = lease.toMillis() / 1000.0;
    }

    @Override
    public Mono<String> tryAcquire(String lockName) {
        return R2dbcPersistenceErrors.translate(Mono.defer(() -> {
            String owner = RequestIdFilter.newRequestId();
            return databaseClient.sql(ACQUIRE)
                    .bind(0, lockName)
                    .bind(1, owner)
                    .bind(2, leaseSeconds)
                    .fetch().rowsUpdated()
                    .filter(updated -> updated == 1)
                    .doOnNext(updated -> held.add(new HeldLock(lockName, owner)))
                    .map(updated -> owner);
        }));
    }

    @Override
    public Mono<Boolean> renew(String lockName, String owner) {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(RENEW)
                .bind(0, leaseSeconds)
                .bind(1, lockName)
                .bind(2, owner)
                .fetch().rowsUpdated()
                .map(updated -> updated == 1));
    }

    @Override
    public Mono<Void> release(String lockName, String owner) {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(RELEASE)
                .bind(0, lockName)
                .bind(1, owner)
                .fetch().rowsUpdated()
                .doOnTerminate(() -> held.remove(new HeldLock(lockName, owner)))
                .then());
    }

    @Override
    public Mono<Boolean> isHeld(String lockName) {
        return R2dbcPersistenceErrors.translate(databaseClient.sql(IS_HELD)
                .bind(0, lockName)
                .map(row -> Boolean.TRUE.equals(row.get("held", Boolean.class)))
                .one());
    }

    @Override
    public void start() {
        running.set(true);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public void stop() {
        stop(() -> { });
    }

    /**
     * Frees every lease this instance still holds and tells Spring when it is done, so the pool is closed after it.
     * It never blocks the thread that stops the context, and a failure or a timeout only leaves the lease to expire.
     */
    @Override
    public void stop(Runnable callback) {
        running.set(false);
        List<HeldLock> pending = List.copyOf(held);
        Flux.fromIterable(pending)
                .concatMap(lock -> release(lock.name(), lock.owner()))
                .then()
                .timeout(STOP_TIMEOUT)
                .onErrorResume(error -> {
                    LOG.warn("Could not free {} indexing lease(s) while stopping; they expire by themselves",
                            pending.size());
                    return Mono.empty();
                })
                .doFinally(signal -> callback.run())
                .subscribe();
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    private record HeldLock(String name, String owner) {
    }
}
