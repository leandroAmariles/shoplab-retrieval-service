package com.shoplab.retrieval.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties({EmbeddingProperties.class, RetrievalFilterProperties.class,
        RetrievalHybridProperties.class, RetrievalSearchProperties.class, PersistenceProperties.class,
        OpenAiEmbeddingClientProperties.class})
public class RetrievalEmbeddingConfig {

    private static final Logger LOG = LoggerFactory.getLogger(RetrievalEmbeddingConfig.class);

    public RetrievalEmbeddingConfig(PersistenceProperties persistence) {
        LOG.info("Persistence mode: {}", persistence.mode());
    }
}
