package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import io.vertx.core.http.RequestOptions;

public class OpaCircuitBreaker extends HttpCircuitBreaker {

    /**
     * Construct an OpaCircuitBreaker.
     *
     * @param builder - Circuit breaker builder
     */
    private OpaCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);

        if (!PropertiesUtils.isLocal()) {
            // Initialize breaker
            RequestOptions requestOptions = new RequestOptions()
                    .setHost("localhost").setPort(8181).setURI("/health").setTimeout(2000L);
            initCircuitBreaker("OPA", requestOptions);
        }
    }

    public static TLCircuitBreakerBuilder<?> builder() {
        return new OpaCircuitBreakerBuilder();
    }

    public static class OpaCircuitBreakerBuilder extends TLCircuitBreakerBuilder<OpaCircuitBreakerBuilder> {

        OpaCircuitBreakerBuilder() {
        }

        @Override
        public TLCircuitBreaker build() {
            return new OpaCircuitBreaker(this);
        }
    }
}
