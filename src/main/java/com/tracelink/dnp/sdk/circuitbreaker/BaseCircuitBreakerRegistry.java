package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;

import java.util.Collection;
import java.util.concurrent.ConcurrentMap;

abstract class BaseCircuitBreakerRegistry {

    private final ConcurrentMap<String, TLCircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();

    protected TLCircuitBreaker getCircuitBreaker(String breakerName,
                                                 Class<?> targetInterface,
                                                 TLCircuitBreakerConfig config,
                                                 TLCircuitBreakerType breakerType) {
        return circuitBreakerMap.computeIfAbsent(breakerName, ign -> {
            TLCircuitBreaker breaker = CircuitBreakerFactory
                    .createCircuitBreaker(breakerName, targetInterface, config, breakerType);
            return registerCircuitBreaker(breaker);
        });
    }

    protected void removeCircuitBreaker(String breakerName) {
        circuitBreakerMap.remove(breakerName);
    }

    protected Collection<TLCircuitBreaker> getAllBreakers() {
        return Lists.newArrayList(circuitBreakerMap.values());
    }

    protected abstract void handleStateTransition(TLCircuitBreaker breaker, CircuitBreakerOnStateTransitionEvent event);

    private TLCircuitBreaker registerCircuitBreaker(TLCircuitBreaker breaker) {
        breaker.getEventPublisher().onStateTransition(event -> handleStateTransition(breaker, event));
        return breaker;
    }
}
