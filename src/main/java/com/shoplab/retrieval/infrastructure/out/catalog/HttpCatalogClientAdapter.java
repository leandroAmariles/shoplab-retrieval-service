package com.shoplab.retrieval.infrastructure.out.catalog;

import com.shoplab.contracts.catalog.client.ProductsApi;
import com.shoplab.contracts.catalog.model.ProductDimensions;
import com.shoplab.contracts.catalog.model.ProductPageResponse;
import com.shoplab.contracts.catalog.model.ProductSummaryResponse;
import com.shoplab.retrieval.application.port.out.CatalogClientPort;
import com.shoplab.retrieval.config.CatalogProperties;
import com.shoplab.retrieval.domain.model.CatalogProductPage;
import com.shoplab.retrieval.domain.model.CatalogProductSnapshot;
import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

/**
 * Outbound HTTP adapter consuming {@code catalog-service} via the generated {@link ProductsApi} interface.
 * Never touches the {@code catalog} database directly (ADR-0015, ADR-0031).
 */
@Component
public class HttpCatalogClientAdapter implements CatalogClientPort {

    private static final Duration RETRY_BACKOFF = Duration.ofMillis(200);

    private final ProductsApi productsApi;
    private final Duration timeout;
    private final int maxRetries;

    @Autowired
    public HttpCatalogClientAdapter(ProductsApi productsApi, CatalogProperties properties) {
        this(productsApi, properties.timeout(), properties.maxRetries());
    }

    public HttpCatalogClientAdapter(ProductsApi productsApi, Duration timeout, int maxRetries) {
        this.productsApi = productsApi;
        this.timeout = timeout;
        this.maxRetries = maxRetries;
    }

    @Override
    public Mono<CatalogProductPage> fetchPage(int page, int size) {
        Mono<CatalogProductPage> call = Mono.defer(() -> productsApi.getProducts(page, size, null, null, null))
                .timeout(timeout)
                .flatMap(response -> Mono.justOrEmpty(response.getBody()))
                .switchIfEmpty(Mono.error(() -> new IllegalStateException("Catalog response had no body")))
                .map(HttpCatalogClientAdapter::toDomainPage);

        if (maxRetries > 0) {
            call = call.retryWhen(Retry.backoff(maxRetries, RETRY_BACKOFF)
                    .filter(HttpCatalogClientAdapter::isTransient)
                    .onRetryExhaustedThrow((spec, signal) -> signal.failure()));
        }
        return call.onErrorMap(error -> !(error instanceof HelpdeskException),
                error -> ExceptionUtil.technical(ResponseCodeEnum.CATALOG_SERVICE_FAILED, error));
    }

    private static boolean isTransient(Throwable error) {
        if (error instanceof WebClientResponseException response) {
            int code = response.getStatusCode().value();
            return code == 502 || code == 503 || code == 504;
        }
        return error instanceof TimeoutException || error instanceof IOException
                || error instanceof WebClientRequestException;
    }

    private static CatalogProductPage toDomainPage(ProductPageResponse response) {
        List<CatalogProductSnapshot> items = response.getContent() == null
                ? List.of()
                : response.getContent().stream().map(HttpCatalogClientAdapter::toSnapshot).toList();
        int page = response.getPage() == null ? 0 : response.getPage();
        boolean last = Boolean.TRUE.equals(response.getLast());
        return new CatalogProductPage(items, page, last);
    }

    private static CatalogProductSnapshot toSnapshot(ProductSummaryResponse dto) {
        BigDecimal price = dto.getReferencePrice() == null ? null : BigDecimal.valueOf(dto.getReferencePrice());
        int stock = dto.getStock() == null ? 0 : dto.getStock();
        ProductDimensions dims = dto.getDimensions();
        com.shoplab.retrieval.domain.model.ProductDimensions domainDims = dims == null ? null
                : new com.shoplab.retrieval.domain.model.ProductDimensions(
                        dims.getLengthCm(), dims.getHeightCm(), dims.getWidthCm());
        return new CatalogProductSnapshot(
                dto.getProductId(),
                dto.getCategoryName(),
                dto.getCategoryNameEn(),
                price,
                stock,
                dto.getWeightG(),
                domainDims);
    }
}
