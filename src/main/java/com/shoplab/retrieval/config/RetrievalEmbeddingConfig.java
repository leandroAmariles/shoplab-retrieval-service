package com.shoplab.retrieval.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties({EmbeddingProperties.class, RetrievalFilterProperties.class})
public class RetrievalEmbeddingConfig {
}
