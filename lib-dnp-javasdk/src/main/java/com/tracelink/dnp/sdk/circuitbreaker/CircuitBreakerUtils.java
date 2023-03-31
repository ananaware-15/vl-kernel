package com.tracelink.dnp.sdk.circuitbreaker;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;

public class CircuitBreakerUtils {

    /**
     * Check whether state is an "open" state.
     *
     * @param state - State to test
     * @return Boolean if the state is an "open" state; false otherwise
     */
    public static boolean isOpenState(CircuitBreaker.State state) {
        return state == CircuitBreaker.State.OPEN || state == CircuitBreaker.State.FORCED_OPEN;
    }
}
