package com.shoplab.retrieval.infrastructure.out.catalog;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import com.shoplab.contracts.catalog.client.ProductsApi;
import com.shoplab.retrieval.config.CatalogConfiguration;
import com.shoplab.retrieval.config.CatalogProperties;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import com.shoplab.retrieval.shared.exception.TechnicalException;
import com.shoplab.retrieval.shared.infrastructure.in.rest.filter.RequestIdFilter;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.test.StepVerifier;

class HttpCatalogClientAdapterTests {

    @RegisterExtension
    static WireMockExtension catalogServer = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort().gzipDisabled(true)).build();

    private HttpCatalogClientAdapter adapter;

    @BeforeEach
    void setup() {
        CatalogProperties properties = new CatalogProperties(catalogServer.baseUrl(), Duration.ofSeconds(2),
                2, 64, Duration.ofSeconds(90), 5, 1);
        ProductsApi api = new CatalogConfiguration().catalogProductsApi(WebClient.builder(), properties);
        adapter = new HttpCatalogClientAdapter(api, properties);
    }

    @Test
    void fetchesPageParsesFieldsAndPropagatesCorrelationHeaders() {
        catalogServer.stubFor(get(urlPathEqualTo("/api/catalog/products"))
                .withQueryParam("page", equalTo("0"))
                .withQueryParam("size", equalTo("2"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("""
                                {
                                  "content": [
                                    {
                                      "productId": "prod-1",
                                      "categoryName": "fashion_calcados",
                                      "categoryNameEn": "fashion_shoes",
                                      "referencePrice": 129.90,
                                      "stock": 42,
                                      "weightG": 500,
                                      "dimensions": {"lengthCm": 30, "heightCm": 12, "widthCm": 20}
                                    }
                                  ],
                                  "page": 0,
                                  "size": 2,
                                  "totalElements": 1,
                                  "totalPages": 1,
                                  "last": true
                                }
                                """)));

        StepVerifier.create(adapter.fetchPage(0, 2)
                        .contextWrite(ctx -> ctx.put(RequestIdFilter.MDC_KEY, "req-cat-1")
                                .put(RequestIdFilter.TRACEPARENT_KEY, "00-abc-def-01")))
                .assertNext(page -> {
                    assertThat(page.last()).isTrue();
                    assertThat(page.content()).hasSize(1);
                    assertThat(page.content().get(0).productId()).isEqualTo("prod-1");
                    assertThat(page.content().get(0).categoryName()).isEqualTo("fashion_calcados");
                    assertThat(page.content().get(0).referencePrice()).isEqualByComparingTo("129.90");
                    assertThat(page.content().get(0).stock()).isEqualTo(42);
                    assertThat(page.content().get(0).dimensions().lengthCm()).isEqualTo(30);
                })
                .verifyComplete();

        catalogServer.verify(getRequestedFor(urlPathEqualTo("/api/catalog/products"))
                .withHeader("X-Request-Id", equalTo("req-cat-1"))
                .withHeader("traceparent", equalTo("00-abc-def-01")));
    }

    @Test
    void retriesTransient503AndSucceeds() {
        catalogServer.stubFor(get(urlPathEqualTo("/api/catalog/products"))
                .inScenario("retry")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(503))
                .willSetStateTo("recovered"));

        catalogServer.stubFor(get(urlPathEqualTo("/api/catalog/products"))
                .inScenario("retry")
                .whenScenarioStateIs("recovered")
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"content\":[],\"page\":0,\"size\":2,\"totalElements\":0,"
                                + "\"totalPages\":0,\"last\":true}")));

        StepVerifier.create(adapter.fetchPage(0, 2))
                .assertNext(page -> assertThat(page.content()).isEmpty())
                .verifyComplete();
    }

    @Test
    void translatesPersistentErrorsIntoTypedCatalogException() {
        catalogServer.stubFor(get(urlPathEqualTo("/api/catalog/products"))
                .willReturn(aResponse().withStatus(500)));

        StepVerifier.create(adapter.fetchPage(0, 2))
                .expectErrorSatisfies(err -> {
                    assertThat(err).isInstanceOf(TechnicalException.class);
                    assertThat(((TechnicalException) err).getResponseCode())
                            .isEqualTo(ResponseCodeEnum.CATALOG_SERVICE_FAILED);
                })
                .verify();
    }
}
