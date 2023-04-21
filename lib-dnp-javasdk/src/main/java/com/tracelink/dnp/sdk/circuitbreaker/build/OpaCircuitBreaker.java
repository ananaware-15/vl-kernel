package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import io.vertx.core.http.RequestOptions;

public class OpaCircuitBreaker extends HttpCircuitBreaker {

    /**
     * Construct an OpaCircuitBreaker.
     *
     * @param builder - Circuit breaker builder
     */
    private OpaCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);

        // Initialize breaker
        if (EnvironmentUtils.getValue("OPA_ENABLE", false)) {
            String uri = EnvironmentUtils.getValue("DISABLE_OPA_BUNDLE_CHECK", false)
                    ? "/health"
                    : "/health?bundles";
            RequestOptions requestOptions = new RequestOptions()
                    .setHost("localhost").setPort(8181).setURI(uri).setTimeout(2000L);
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



