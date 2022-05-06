package com.tracelink.dnp.sdk.circuitbreaker;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.operator.CircuitBreakerOperator;
import io.vavr.CheckedFunction0;

public class TLCircuitBreaker {

    protected final CircuitBreaker circuitBreaker;

    /**
     * Construct a TLCircuitBreaker.
     *
     * @param name                 - The name of the CircuitBreaker
     * @param circuitBreakerConfig - A custom CircuitBreaker configuration
     */
    public TLCircuitBreaker(String name, CircuitBreakerConfig circuitBreakerConfig) {
        this.circuitBreaker = CircuitBreaker.of(name, circuitBreakerConfig);
    }

    /**
     * Returns an EventPublisher which can be used to register event consumers.
     *
     * @return an EventPublisher
     */
    public CircuitBreaker.EventPublisher getEventPublisher() {
        return circuitBreaker.getEventPublisher();
    }

    /**
     * Creates a CircuitBreakerOperator.
     *
     * @param <T> - Operator type
     * @return CircuitBreakerOperator
     */
    public <T> CircuitBreakerOperator<T> circuitBreakerOperator() {
        return CircuitBreakerOperator.of(circuitBreaker);
    }

    /**
     * Returns a supplier which is decorated by a CircuitBreaker.
     *
     * @param supplier - The original supplier
     * @param <T>      - The type of results supplied by this supplier
     * @return A supplier which is decorated by a CircuitBreaker
     */
    public <T> CheckedFunction0<T> decorateCheckedSupplier(CheckedFunction0<T> supplier) {
        return CircuitBreaker.decorateCheckedSupplier(circuitBreaker, supplier);
    }
}
