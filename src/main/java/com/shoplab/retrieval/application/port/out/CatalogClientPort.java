package com.shoplab.retrieval.application.port.out;

import com.shoplab.retrieval.domain.model.CatalogProductPage;
import reactor.core.publisher.Mono;

/** Outbound HTTP client port for reading paginated catalog products from catalog-service. */
public interface CatalogClientPort {

    Mono<CatalogProductPage> fetchPage(int page, int size);
}
