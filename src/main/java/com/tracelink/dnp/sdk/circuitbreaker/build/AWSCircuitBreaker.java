package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import software.amazon.awssdk.core.exception.NonRetryableException;
import software.amazon.awssdk.core.exception.SdkServiceException;

public class AWSCircuitBreaker extends TLCircuitBreaker {

    /**
     * Construct a TLCircuitBreaker.
     *
     * @param builder - Circuit breaker builder
     */
    private AWSCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);
    }

    @Override
    protected CircuitBreaker createCircuitBreaker(String name, CircuitBreakerConfig.Builder configBuilder) {
        configBuilder.recordException(ex -> {
            if (ex instanceof SdkServiceException) {
                return ((SdkServiceException) ex).isThrottlingException();
            } else {
                return (ex instanceof NonRetryableException);
            }
        });

        return super.createCircuitBreaker(name, configBuilder);
    }

    public static TLCircuitBreakerBuilder<?> builder() {
        return new AWSCircuitBreakerBuilder();
    }

    public static class AWSCircuitBreakerBuilder extends TLCircuitBreakerBuilder<AWSCircuitBreakerBuilder> {

        AWSCircuitBreakerBuilder() {
        }

        @Override
        public TLCircuitBreaker build() {
            return new AWSCircuitBreaker(this);
        }
    }
}
