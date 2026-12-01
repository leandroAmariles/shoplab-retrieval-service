package com.shoplab.retrieval.application.port.in;

import com.shoplab.retrieval.domain.model.CatalogSyncCommand;
import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import reactor.core.publisher.Mono;

/** Triggers an asynchronous catalog synchronization run into retrieval-service. */
public interface SyncCatalogServicePort {

    Mono<CatalogSyncStatus> triggerSync(CatalogSyncCommand command);
}
