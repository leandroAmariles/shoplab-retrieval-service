package com.shoplab.retrieval.domain.model;

import java.util.List;

/** Paginated slice of products returned by catalog-service. */
public record CatalogProductPage(List<CatalogProductSnapshot> content, int page, boolean last) {
}
