package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import io.vertx.core.http.RequestOptions;

public class TLDBCircuitBreaker extends HttpCircuitBreaker {

    /**
     * Construct a TLCircuitBreaker.
     *
     * @param builder - Circuit breaker builder
     */
    private TLDBCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);

        /* Uncomment for TLNK-60841
        if (EnvironmentUtils.isWvEnabled()) {
            // Initialize breaker
            RequestOptions requestOptions = new RequestOptions()
                    .setHost("localhost").setPort(8888).setURI("/health-check").setTimeout(2000L);
            initCircuitBreaker("TLDB", requestOptions);
        }
        */
    }

    public static TLCircuitBreakerBuilder<?> builder() {
        return new TLDBCircuitBreakerBuilder();
    }

    public static class TLDBCircuitBreakerBuilder extends TLCircuitBreakerBuilder<TLDBCircuitBreakerBuilder> {

        TLDBCircuitBreakerBuilder() {
        }

        @Override
        public TLCircuitBreaker build() {
            return new TLDBCircuitBreaker(this);
        }
    }
}
