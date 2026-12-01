package com.shoplab.retrieval.application.port.out;

import java.time.Duration;

/** Observability port for catalog synchronization and natural-language product search metrics. */
public interface CatalogMetricsPort {

    void recordSyncProducts(String outcome, int count);

    void recordSyncDuration(String status, Duration duration);

    void recordSearch(Duration duration, int resultsCount);
}
