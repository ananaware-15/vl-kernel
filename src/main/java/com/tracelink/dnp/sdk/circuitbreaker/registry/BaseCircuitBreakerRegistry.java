package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.circuitbreaker.build.CircuitBreakerFactory;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;

abstract class BaseCircuitBreakerRegistry {

    private final ConcurrentMap<String, TLCircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();

    /**
     * Get the circuit breaker with the given name.  Will create a new circuit breaker if one does not exist.
     *
     * @param breakerName     - Circuit breaker name
     * @param targetInterface - Target interface, for special circuit breakers (can be null)
     * @param config          - Circuit breaker configuration
     * @param breakerType     - Circuit breaker type
     * @param dependsOn       - List of circuit breakers this breaker depends on
     * @return TLCircuitBreaker
     */
    protected TLCircuitBreaker getCircuitBreaker(String breakerName,
                                                 Class<?> targetInterface,
                                                 TLCircuitBreakerConfig config,
                                                 TLCircuitBreakerType breakerType,
                                                 Set<String> dependsOn) {
        return circuitBreakerMap.computeIfAbsent(breakerName, ign -> {
            TLCircuitBreaker breaker = CircuitBreakerFactory
                    .createCircuitBreaker(breakerName, targetInterface, config, breakerType, dependsOn,
                            (brkr) -> removeCircuitBreaker(breakerName));
            return registerCircuitBreaker(breaker);
        });
    }

    private void removeCircuitBreaker(String breakerName) {
        circuitBreakerMap.remove(breakerName);
    }

    protected Collection<TLCircuitBreaker> getAllBreakers() {
        return Lists.newArrayList(circuitBreakerMap.values());
    }

    protected abstract void publishMessage(CircuitBreakerTransitionMessage message);

    private TLCircuitBreaker registerCircuitBreaker(TLCircuitBreaker breaker) {
        breaker.getEventPublisher().onStateTransition(event -> handleStateTransition(breaker, event));
        return breaker;
    }

    private void handleStateTransition(TLCircuitBreaker breaker, CircuitBreakerOnStateTransitionEvent event) {
        CircuitBreaker.StateTransition transition = event.getStateTransition();
        CircuitBreakerTransitionMessage changeMessage =
                new CircuitBreakerTransitionMessage(breaker.getName(),
                        breaker.getType(),
                        transition.getFromState(),
                        transition.getToState());
        publishMessage(changeMessage);
    }
}
