package com.shoplab.retrieval.infrastructure.out.persistence;

import com.shoplab.retrieval.shared.exception.ExceptionUtil;
import com.shoplab.retrieval.shared.exception.HelpdeskException;
import com.shoplab.retrieval.shared.exception.ResponseCodeEnum;
import io.r2dbc.spi.R2dbcException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import org.springframework.dao.DataAccessException;
import org.springframework.transaction.TransactionException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * The one place that turns the failures of the database into the typed exception of the service: any
 * {@code DataAccessException}, {@code R2dbcException} or {@code TransactionException} becomes a
 * {@code TechnicalException(DATABASE_UNAVAILABLE)} that keeps the original as its cause. What the adapters raise
 * themselves (an invalid vector, for example) is already typed and passes through. Nothing here knows HTTP: the
 * handler of the service maps the exception to a response.
 */
final class R2dbcPersistenceErrors {

    private R2dbcPersistenceErrors() {
    }

    static <T> Mono<T> translate(Mono<T> source) {
        return source.onErrorMap(R2dbcPersistenceErrors::isDatabaseFailure, R2dbcPersistenceErrors::unavailable);
    }

    static <T> Flux<T> translate(Flux<T> source) {
        return source.onErrorMap(R2dbcPersistenceErrors::isDatabaseFailure, R2dbcPersistenceErrors::unavailable);
    }

    static boolean isDatabaseFailure(Throwable error) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = error; cause != null && visited.add(cause); cause = cause.getCause()) {
            if (cause instanceof HelpdeskException) {
                return false;
            }
            if (cause instanceof DataAccessException || cause instanceof R2dbcException
                    || cause instanceof TransactionException) {
                return true;
            }
        }
        return false;
    }

    static Throwable unavailable(Throwable error) {
        return ExceptionUtil.technical(ResponseCodeEnum.DATABASE_UNAVAILABLE, error);
    }
}
