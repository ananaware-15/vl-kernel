package com.tracelink.dnp.sdk.circuitbreaker;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class CircuitBreakerUtilsTest {

    @Test
    public void testIsOpenState() {
        assertTrue(CircuitBreakerUtils.isOpenState(CircuitBreaker.State.OPEN));
        assertTrue(CircuitBreakerUtils.isOpenState(CircuitBreaker.State.FORCED_OPEN));
        assertFalse(CircuitBreakerUtils.isOpenState(CircuitBreaker.State.HALF_OPEN));
        assertFalse(CircuitBreakerUtils.isOpenState(CircuitBreaker.State.CLOSED));
    }
}
