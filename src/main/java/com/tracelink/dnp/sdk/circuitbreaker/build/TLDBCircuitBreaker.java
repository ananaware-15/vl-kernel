package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;

public class TLDBCircuitBreaker extends TLCircuitBreaker {

    /**
     * Construct a TLCircuitBreaker.
     *
     * @param builder - Circuit breaker builder
     */
    private TLDBCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);

        /*
         TODO: TLNK-51627 - Initialization of TLDB Circuit Breaker

         When created the TLDB circuit breaker should be initialized in the OPEN state
         and a poll task should be started.  The poll task will periodically call the
         TLDB health check endpoint, and once it returns healthy transition the circuit
         breaker to CLOSED and stop polling.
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
