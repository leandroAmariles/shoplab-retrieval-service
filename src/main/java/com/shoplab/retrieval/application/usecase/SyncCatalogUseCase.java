package com.shoplab.retrieval.application.usecase;

import com.shoplab.retrieval.application.port.in.SyncCatalogServicePort;
import com.shoplab.retrieval.application.port.out.CatalogChunkStorePort;
import com.shoplab.retrieval.application.port.out.CatalogClientPort;
import com.shoplab.retrieval.application.port.out.CatalogMetricsPort;
import com.shoplab.retrieval.application.port.out.EmbeddingPort;
import com.shoplab.retrieval.application.port.out.IndexingLockPort;
import com.shoplab.retrieval.config.CatalogProperties;
import com.shoplab.retrieval.domain.model.CatalogProductPage;
import com.shoplab.retrieval.domain.model.CatalogProductSnapshot;
import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import com.shoplab.retrieval.domain.model.CatalogSyncSummary;
import com.shoplab.retrieval.domain.model.EmbeddedProductChunk;
import com.shoplab.retrieval.domain.model.ProductChunkData;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import com.shoplab.retrieval.domain.model.enums.CatalogSyncState;
import com.shoplab.retrieval.domain.model.enums.EmbeddingPurpose;
import com.shoplab.retrieval.domain.service.CatalogTextFormatter;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Synchronizes the product catalog from {@code catalog-service} into vectorized chunks inside
 * {@code retrieval-service} asynchronously while holding a database lease lock.
 */
@Service
public class SyncCatalogUseCase implements SyncCatalogServicePort {

    private static final Logger LOG = LoggerFactory.getLogger(SyncCatalogUseCase.class);
    private static final long UUID_VERSION_MASK = 0xF000L;
    private static final long UUID_VERSION_4 = 0x4000L;
    private static final long UUID_VARIANT_MASK = 0xC000000000000000L;
    private static final long UUID_VARIANT_RFC_4122 = 0x8000000000000000L;

    private final CatalogClientPort catalogClient;
    private final CatalogChunkStorePort store;
    private final EmbeddingPort embedding;
    private final IndexingLockPort indexingLock;
    private final CatalogTextFormatter formatter;
    private final CatalogMetricsPort metrics;
    private final CatalogProperties properties;

    public SyncCatalogUseCase(CatalogClientPort catalogClient, CatalogChunkStorePort store,
            EmbeddingPort embedding, IndexingLockPort indexingLock, CatalogTextFormatter formatter,
            CatalogMetricsPort metrics, CatalogProperties properties) {
        this.catalogClient = catalogClient;
        this.store = store;
        this.embedding = embedding;
        this.indexingLock = indexingLock;
        this.formatter = formatter;
        this.metrics = metrics;
        this.properties = properties;
    }

    @Override
    public Mono<CatalogSyncStatus> triggerSync(CatalogSyncCommand command) {
        return Mono.defer(() -> {
            CatalogSyncCommand effective = command == null ? new CatalogSyncCommand(false, null) : command;
            if (effective.maxProducts() != null && effective.maxProducts() < 1) {
                return Mono.error(ExceptionUtil.business(ResponseCodeEnum.CATALOG_SYNC_INVALID_PARAMETER));
            }
            return indexingLock.tryAcquire(RetrievalConstants.CATALOG_LOCK_NAME)
                    .switchIfEmpty(Mono.error(
                            () -> ExceptionUtil.business(ResponseCodeEnum.CATALOG_SYNC_ALREADY_RUNNING)))
                    .flatMap(lockOwner -> startBackgroundRun(lockOwner, effective));
        });
    }

    private Mono<CatalogSyncStatus> startBackgroundRun(String lockOwner, CatalogSyncCommand command) {
        UUID runId = newRunId();
        String model = embedding.modelName();
        return store.reconcileOrphanRunningRuns(RetrievalConstants.CATALOG_SYNC_INTERRUPTED_CODE,
                        "Previous catalog synchronization ended unexpectedly")
                .then(store.createSyncRun(runId, model, command))
                .onErrorResume(error -> indexingLock.release(RetrievalConstants.CATALOG_LOCK_NAME, lockOwner)
                        .onErrorResume(ignored -> Mono.empty())
                        .then(Mono.error(error)))
                .flatMap(created -> Mono.deferContextual(ctx -> {
                    executeSync(runId, lockOwner, command)
                            .contextWrite(ctx)
                            .onErrorResume(error -> Mono.empty())
                            .subscribe();
                    return Mono.just(created);
                }));
    }

    /**
     * Executes the full synchronization pipeline; exposed package-private for deterministic testing.
     *
     * <p>The pages are walked with {@code expand}: the state after page N is emitted only once its hashes, vectors,
     * chunks and counters are stored, and only then is page N + 1 requested from the catalog. Nothing is fetched ahead
     * and nothing grows with the number of pages (no recursion of subscriptions).
     */
    Mono<CatalogSyncSummary> executeSync(UUID runId, String lockOwner, CatalogSyncCommand command) {
        long startedAt = System.nanoTime();
        String model = embedding.modelName();
        return store.findCatalogDocumentId()
                .flatMapMany(catalogDocId -> Flux.just(new SyncProgress(runId, lockOwner, catalogDocId, model,
                                command, startedAt, 0, 0, 0, 0, false, 0, false))
                        .expand(state -> state.finished() ? Flux.empty() : nextState(state)))
                .last()
                .flatMap(this::finalizeSuccess)
                .onErrorResume(error -> finalizeFailure(runId, lockOwner, model, startedAt, error));
    }

    /** Renews the lease and only then asks the catalog for the next page: the fetch is not built before that. */
    private Mono<SyncProgress> nextState(SyncProgress state) {
        return Mono.defer(() -> renewLease(state.lockOwner())
                .then(Mono.defer(() -> catalogClient.fetchPage(state.nextPage(), properties.pageSize())))
                .flatMap(catalogPage -> processFetchedPage(state, catalogPage)));
    }

    /** Stops the run when another instance took the lease, which happens if this one stalled past its expiry. */
    private Mono<Void> renewLease(String lockOwner) {
        return indexingLock.renew(RetrievalConstants.CATALOG_LOCK_NAME, lockOwner)
                .flatMap(renewed -> renewed
                        ? Mono.<Void>empty()
                        : Mono.error(new IllegalStateException("Catalog synchronization lock lost")));
    }

    private Mono<SyncProgress> processFetchedPage(SyncProgress state, CatalogProductPage catalogPage) {
        List<CatalogProductSnapshot> rawItems = catalogPage.content() == null ? List.of() : catalogPage.content();
        List<CatalogProductSnapshot> items = capItems(rawItems, state.productsRead(), state.command().maxProducts());
        boolean reachedCap = state.command().maxProducts() != null
                && (state.productsRead() + items.size()) >= state.command().maxProducts();
        boolean completedAllPages = catalogPage.last() || rawItems.isEmpty();

        if (items.isEmpty()) {
            return Mono.just(state.endedWith(completedAllPages));
        }

        List<ProductChunkData> formatted = items.stream().map(formatter::format).toList();
        List<String> productIds = formatted.stream().map(ProductChunkData::productId).toList();

        return store.findExistingHashes(productIds, state.model())
                .flatMap(existingHashes -> applyPageChanges(state, formatted, existingHashes))
                .flatMap(updatedState -> store.updateSyncProgress(
                                updatedState.runId(), updatedState.productsRead(),
                                updatedState.indexedCount(), updatedState.unchangedCount(),
                                updatedState.failedCount())
                        .thenReturn(updatedState))
                .map(updatedState -> completedAllPages || reachedCap
                        ? updatedState.endedWith(completedAllPages)
                        : updatedState.withNextPage());
    }

    private Mono<SyncProgress> applyPageChanges(SyncProgress state, List<ProductChunkData> formatted,
            Map<String, String> existingHashes) {
        List<String> unchangedIds = new ArrayList<>();
        List<ProductChunkData> toEmbed = new ArrayList<>();

        for (ProductChunkData chunk : formatted) {
            String existingHash = existingHashes.get(chunk.productId());
            if (!state.command().force() && chunk.contentHash().equals(existingHash)) {
                unchangedIds.add(chunk.productId());
            } else {
                toEmbed.add(chunk);
            }
        }

        Mono<Integer> touchMono = unchangedIds.isEmpty()
                ? Mono.just(0)
                : store.touchSyncRunId(unchangedIds, state.runId());

        Mono<Integer> embedAndSaveMono = toEmbed.isEmpty()
                ? Mono.just(0)
                : embedAndSaveBatches(state, toEmbed);

        return touchMono.then(embedAndSaveMono)
                .map(saved -> state.advance(formatted.size(), saved, unchangedIds.size()));
    }

    /** The lease is renewed before every batch: embedding one is the slowest step of a page. */
    private Mono<Integer> embedAndSaveBatches(SyncProgress state, List<ProductChunkData> chunks) {
        List<List<ProductChunkData>> batches = partition(chunks, properties.embeddingBatchSize());
        return Flux.fromIterable(batches)
                .concatMap(batch -> renewLease(state.lockOwner())
                        .then(Mono.defer(() -> embedBatch(batch)))
                        .flatMap(embedded -> store.upsertProductChunks(state.catalogDocId(), embedded, state.model(),
                                state.runId())))
                .reduce(0, Integer::sum);
    }

    private Mono<List<EmbeddedProductChunk>> embedBatch(List<ProductChunkData> batch) {
        List<String> texts = batch.stream().map(ProductChunkData::content).toList();
        return embedding.embed(texts, EmbeddingPurpose.DOCUMENT_INDEX)
                .map(vectors -> {
                    if (vectors.size() != batch.size()) {
                        throw ExceptionUtil.technical(ResponseCodeEnum.EMBEDDING_SERVICE_FAILED,
                                new IllegalStateException("Expected " + batch.size() + " vectors but got "
                                        + vectors.size()));
                    }
                    List<EmbeddedProductChunk> embedded = new ArrayList<>(batch.size());
                    for (int i = 0; i < batch.size(); i++) {
                        embedded.add(new EmbeddedProductChunk(batch.get(i), vectors.get(i)));
                    }
                    return embedded;
                });
    }

    private Mono<CatalogSyncSummary> finalizeSuccess(SyncProgress state) {
        boolean shouldPrune = state.completedAllPages()
                && state.command().maxProducts() == null
                && state.failedCount() == 0;
        Mono<Integer> deleteMono = shouldPrune ? store.deleteStaleProducts(state.runId()) : Mono.just(0);

        return deleteMono.flatMap(deleted -> store.completeSyncRun(
                        state.runId(), state.productsRead(), state.indexedCount(),
                        state.unchangedCount(), deleted, state.failedCount())
                .then(releaseLockQuietly(state.lockOwner()))
                .then(Mono.fromSupplier(() -> {
                    Duration elapsed = Duration.ofNanos(System.nanoTime() - state.startedAt());
                    metrics.recordSyncProducts("indexed", state.indexedCount());
                    metrics.recordSyncProducts("unchanged", state.unchangedCount());
                    metrics.recordSyncProducts("deleted", deleted);
                    metrics.recordSyncDuration("completed", elapsed);
                    LOG.info("Catalog sync completed: runId={}, model={}, read={}, indexed={}, unchanged={}, "
                                    + "deleted={}, durationMs={}",
                            state.runId(), state.model(), state.productsRead(), state.indexedCount(),
                            state.unchangedCount(), deleted, elapsed.toMillis());
                    return new CatalogSyncSummary(state.runId(), CatalogSyncState.COMPLETED, state.model(),
                            state.productsRead(), state.indexedCount(), state.unchangedCount(), deleted,
                            state.failedCount(), elapsed.toMillis(), null);
                })));
    }

    private Mono<CatalogSyncSummary> finalizeFailure(UUID runId, String lockOwner, String model,
            long startedAt, Throwable error) {
        String errorCode = error instanceof HelpdeskException helpdesk
                ? helpdesk.getResponseCode().getCode()
                : ResponseCodeEnum.UNEXPECTED_ERROR.getCode();
        String detail = error.getMessage();

        return store.findLatestSyncRun()
                .map(opt -> opt.filter(s -> runId.equals(s.runId()))
                        .orElse(new CatalogSyncSummaryAdapter(0, 0, 0, 0).toStatus(runId, model)))
                .onErrorReturn(CatalogSyncStatus.idle(model))
                .flatMap(current -> store.failSyncRun(
                        runId, current.productsRead(), current.indexedCount(), current.unchangedCount(),
                        current.failedCount() + 1, errorCode, detail)
                        .onErrorResume(ignored -> Mono.empty())
                        .then(releaseLockQuietly(lockOwner))
                        .then(Mono.fromSupplier(() -> {
                            Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);
                            metrics.recordSyncProducts("failed", 1);
                            metrics.recordSyncDuration("failed", elapsed);
                            LOG.error("Catalog sync failed: runId={}, model={}, errorCode={}, durationMs={}",
                                    runId, model, errorCode, elapsed.toMillis(), error);
                            return new CatalogSyncSummary(runId, CatalogSyncState.FAILED, model,
                                    current.productsRead(), current.indexedCount(), current.unchangedCount(),
                                    0, current.failedCount() + 1, elapsed.toMillis(), errorCode);
                        })));
    }

    private Mono<Void> releaseLockQuietly(String lockOwner) {
        return indexingLock.release(RetrievalConstants.CATALOG_LOCK_NAME, lockOwner)
                .onErrorResume(error -> {
                    LOG.warn("Failed to release catalog indexing lock cleanly");
                    return Mono.empty();
                });
    }

    private static List<CatalogProductSnapshot> capItems(List<CatalogProductSnapshot> items, int readSoFar,
            Integer maxProducts) {
        if (maxProducts == null) {
            return items;
        }
        int remaining = Math.max(0, maxProducts - readSoFar);
        if (items.size() <= remaining) {
            return items;
        }
        return items.subList(0, remaining);
    }

    private static <T> List<List<T>> partition(List<T> source, int batchSize) {
        List<List<T>> batches = new ArrayList<>();
        for (int i = 0; i < source.size(); i += batchSize) {
            batches.add(source.subList(i, Math.min(source.size(), i + batchSize)));
        }
        return batches;
    }

    private static UUID newRunId() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        long msb = (random.nextLong() & ~UUID_VERSION_MASK) | UUID_VERSION_4;
        long lsb = (random.nextLong() & ~UUID_VARIANT_MASK) | UUID_VARIANT_RFC_4122;
        return new UUID(msb, lsb);
    }

    private record SyncProgress(
            UUID runId,
            String lockOwner,
            UUID catalogDocId,
            String model,
            CatalogSyncCommand command,
            long startedAt,
            int productsRead,
            int indexedCount,
            int unchangedCount,
            int failedCount,
            boolean completedAllPages,
            int nextPage,
            boolean finished) {

        SyncProgress advance(int readDelta, int indexedDelta, int unchangedDelta) {
            return new SyncProgress(runId, lockOwner, catalogDocId, model, command, startedAt,
                    productsRead + readDelta, indexedCount + indexedDelta,
                    unchangedCount + unchangedDelta, failedCount, completedAllPages, nextPage, finished);
        }

        SyncProgress withNextPage() {
            return new SyncProgress(runId, lockOwner, catalogDocId, model, command, startedAt,
                    productsRead, indexedCount, unchangedCount, failedCount, completedAllPages, nextPage + 1, false);
        }

        SyncProgress endedWith(boolean allPages) {
            return new SyncProgress(runId, lockOwner, catalogDocId, model, command, startedAt,
                    productsRead, indexedCount, unchangedCount, failedCount, allPages, nextPage, true);
        }
    }

    private record CatalogSyncSummaryAdapter(int read, int indexed, int unchanged, int failed) {
        CatalogSyncStatus toStatus(UUID runId, String model) {
            return new CatalogSyncStatus(runId, CatalogSyncState.RUNNING, model, false, null,
                    read, indexed, unchanged, 0, failed, null, null, null, null);
        }
    }
}
