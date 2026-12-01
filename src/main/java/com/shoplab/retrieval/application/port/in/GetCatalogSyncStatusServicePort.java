package com.shoplab.retrieval.application.port.in;

import com.shoplab.retrieval.domain.model.CatalogSyncStatus;
import reactor.core.publisher.Mono;

/** Reads the observable status of the latest catalog synchronization run. */
public interface GetCatalogSyncStatusServicePort {

    Mono<CatalogSyncStatus> getStatus();
}
