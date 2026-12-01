package com.shoplab.retrieval.infrastructure.out.metrics;

import com.shoplab.retrieval.application.port.out.CatalogMetricsPort;
import com.shoplab.retrieval.domain.model.constants.RetrievalConstants;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.stereotype.Component;

/** Prometheus metrics for catalog indexing synchronization and semantic product search. */
@Component
public class MicrometerCatalogMetrics implements CatalogMetricsPort {

    private final MeterRegistry registry;

    public MicrometerCatalogMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void recordSyncProducts(String outcome, int count) {
        if (count <= 0) {
            return;
        }
        Counter.builder(RetrievalConstants.CATALOG_SYNC_PRODUCTS_METRIC)
                .description("Catalog products processed during synchronization by outcome")
                .tag(RetrievalConstants.OUTCOME_TAG, outcome)
                .register(registry)
                .increment(count);
    }

    @Override
    public void recordSyncDuration(String status, Duration duration) {
        Timer.builder(RetrievalConstants.CATALOG_SYNC_DURATION_METRIC)
                .description("Duration of a catalog synchronization run by terminal status")
                .tag(RetrievalConstants.STATUS_TAG, status)
                .publishPercentileHistogram()
                .register(registry)
                .record(duration);
    }

    @Override
    public void recordSearch(Duration duration, int resultsCount) {
        Timer.builder(RetrievalConstants.CATALOG_SEARCH_DURATION_METRIC)
                .description("Duration of a natural-language catalog product search")
                .publishPercentileHistogram()
                .register(registry)
                .record(duration);
        Counter.builder(RetrievalConstants.CATALOG_SEARCH_RESULTS_METRIC)
                .description("Number of products returned by catalog product searches")
                .register(registry)
                .increment(resultsCount);
    }
}
