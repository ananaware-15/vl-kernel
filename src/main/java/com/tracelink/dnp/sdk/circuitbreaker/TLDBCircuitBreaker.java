package com.tracelink.dnp.sdk.circuitbreaker;

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;

public class TLDBCircuitBreaker extends TLCircuitBreaker {

    /**
     * Construct a TLCircuitBreaker.
     *
     * @param name                 - The name of the CircuitBreaker
     * @param circuitBreakerConfig - A custom CircuitBreaker configuration
     * @param type                 - Circuit Breaker type (ignored)
     */
    TLDBCircuitBreaker(String name, CircuitBreakerConfig circuitBreakerConfig, TLCircuitBreakerType type) {
        super(name, circuitBreakerConfig, TLCircuitBreakerType.RESOURCE);

        /*
         TODO: TLNK-51627 - Initialization of TLDB Circuit Breaker

         When created the TLDB circuit breaker should be initialized in the OPEN state
         and a poll task should be started.  The poll task will periodically call the
         TLDB health check endpoint, and once it returns healthy transition the circuit
         breaker to CLOSED and stop polling.
         */
    }
}
