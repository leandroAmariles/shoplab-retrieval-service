package com.shoplab.retrieval.blockhound;

import static org.assertj.core.api.Assertions.assertThat;

import com.shoplab.retrieval.support.ReactivePersistenceIntegrationTestBase;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

/**
 * The counterpart of the JDBC detection test: R2DBC queries run on the non-blocking schedulers, the ones where
 * BlockHound rejects any blocking call, and nothing is detected (specs/LAB-138, US5).
 */
class R2dbcNotBlockingTests extends ReactivePersistenceIntegrationTestBase {

    @Autowired
    private DatabaseClient databaseClient;

    @Test
    void aR2dbcQueryOnTheNonBlockingSchedulerIsNotDetected() {
        Flux<Integer> queries = Flux.range(0, 20)
                .flatMap(index -> databaseClient.sql("SELECT $1::int AS number").bind(0, index)
                        .map(row -> row.get("number", Integer.class)).one(), 5)
                .subscribeOn(Schedulers.parallel());

        StepVerifier.create(queries.collectList())
                .assertNext(numbers -> assertThat(numbers).hasSize(20).contains(0, 19))
                .expectComplete()
                .verify(Duration.ofSeconds(30));
    }
}
