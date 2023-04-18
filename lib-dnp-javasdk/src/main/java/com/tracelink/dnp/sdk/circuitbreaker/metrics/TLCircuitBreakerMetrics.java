package com.tracelink.dnp.sdk.circuitbreaker.metrics;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Timer;

import java.util.concurrent.TimeUnit;

public interface TLCircuitBreakerMetrics {

    /**
     * Returns a snapshot for the metrics over the lifetime of the circuit breaker.
     *
     * @return Lifetime snapshot
     */
    TLSnapshot getTotalsSnapshot();

    /**
     * Returns a snapshot for the metrics for the current sliding window.
     *
     * @return Window snapshot
     */
    TLSnapshot getWindowSnapshot();

    /**
     * Get the total number of calls that were not permitted.
     *
     * @return Total number of not permitted calls
     */
    long getTotalNotPermittedCalls();

    /**
     * Records a successful call.
     *
     * @param duration     - Call duration
     * @param durationUnit - Call duration units
     */
    void recordSuccess(long duration, TimeUnit durationUnit);

    /**
     * Records a failed call.
     *
     * @param duration     - Call duration
     * @param durationUnit - Call duration units
     */
    void recordError(long duration, TimeUnit durationUnit);

    /**
     * Records that a call was not permitted by the circuit breaker.
     */
    void recordCallNotPermitted();

    /**
     * Records the time it takes the circuit breaker to start.
     *
     * @param sample - Startup timer sample
     */
    void recordStartup(Timer.Sample sample);

    /**
     * Records the time it takes the circuit breaker to start.
     *
     * @param amount - Duration of startup
     * @param unit   - Time unit for the amount being recorded
     */
    void recordStartup(long amount, TimeUnit unit);

    /**
     * Records a state transition.
     *
     * @param fromState - From state
     * @param toState   - To state
     */
    void recordStateTransition(CircuitBreaker.State fromState, CircuitBreaker.State toState);

    /**
     * Close the metrics.
     */
    void close();
}
