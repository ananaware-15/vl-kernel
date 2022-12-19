package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.sdk.circuitbreaker.build.TLCircuitBreakerBuilder;

import java.util.concurrent.TimeUnit;

public class TLToggleCircuitBreaker extends TLCircuitBreaker {

    /**
     * Construct a TLToggleCircuitBreaker, a breaker with two states: FORCED_OPEN and CLOSED.
     *
     * @param builder - Circuit breaker builder
     */
    public TLToggleCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);
    }

    @Override
    public void onSuccess(long duration, TimeUnit durationUnit) {
        super.onSuccess(duration, durationUnit);
        circuitBreaker.transitionToClosedState();
    }

    @Override
    public void onError(long duration, TimeUnit durationUnit, Throwable throwable) {
        super.onError(duration, durationUnit, throwable);
        circuitBreaker.transitionToForcedOpenState();
    }

    public static TLCircuitBreakerBuilder<?> builder() {
        return new TLToggleCircuitBreakerBuilder();
    }

    public static class TLToggleCircuitBreakerBuilder extends TLCircuitBreakerBuilder<TLToggleCircuitBreakerBuilder> {
        TLToggleCircuitBreakerBuilder() {
        }

        @Override
        public TLCircuitBreaker build() {
            return new TLToggleCircuitBreaker(this);
        }
    }
}
