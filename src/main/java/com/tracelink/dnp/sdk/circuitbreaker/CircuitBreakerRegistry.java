package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleMessengerCollection;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerStateChangeMessage;
import com.tracelink.dnp.sdk.pubsub.messages.ResourceCircuitBreakerStateChangeMessage;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;

import java.util.List;
import java.util.Map;

public class CircuitBreakerRegistry {

    private static final List<CircuitBreaker.State> STATES = List.of(
            CircuitBreaker.State.CLOSED, CircuitBreaker.State.HALF_OPEN, CircuitBreaker.State.OPEN);

    private final ModuleContext moduleContext;
    private final VerticleMessenger verticleMessenger;
    private final Map<String, TLCircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();
    private final Object calcStateLock = new Object();

    /**
     * Construct CircuitBreakerRegistry.
     *
     * @param moduleContext - Module context
     */
    public CircuitBreakerRegistry(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        this.verticleMessenger = VerticleMessengerCollection.get(moduleContext);
        CircuitBreakerRegistryCollection.add(moduleContext, this);
    }

    /**
     * Get the circuit breaker for the target interface.  Will create a new circuit breaker if one does not exist.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     * @return CircuitBreaker
     */
    public TLCircuitBreaker getCircuitBreaker(Class<?> targetInterface) {
        String key = getKey(targetInterface);
        return circuitBreakerMap.computeIfAbsent(key, ign -> {
            TLCircuitBreaker breaker = CircuitBreakerFactory.createCircuitBreaker(targetInterface, moduleContext);
            return registerCircuitBreaker(breaker);
        });
    }

    /**
     * Remove specific circuit breaker from the registry.
     *
     * @param targetInterface - Interface of the proxy class which will use the breaker
     */
    public void removeCircuitBreaker(Class<?> targetInterface) {
        circuitBreakerMap.remove(getKey(targetInterface));
    }

    /**
     * Close the registry.
     */
    public void close() {
        circuitBreakerMap.clear();
        CircuitBreakerRegistryCollection.remove(moduleContext);
    }

    private static String getKey(Class<?> targetInterface) {
        return targetInterface.getName();
    }

    private TLCircuitBreaker registerCircuitBreaker(TLCircuitBreaker breaker) {
        breaker.getEventPublisher().onStateTransition(event -> handleStateTransition(breaker, event));
        return breaker;
    }

    private void handleStateTransition(TLCircuitBreaker breaker, CircuitBreakerOnStateTransitionEvent event) {
        if (event.getEventType() == CircuitBreakerEvent.Type.STATE_TRANSITION) {
            CircuitBreaker.StateTransition transition = event.getStateTransition();
            if (breaker.getType() == TLCircuitBreakerType.HANDLER) {
                CircuitBreakerStateChangeMessage changeMessage =
                        new CircuitBreakerStateChangeMessage(breaker.getName(),
                                transition.getFromState(),
                                transition.getToState());
                verticleMessenger.publish(VerticleTopic.HANDLER_CIRCUIT_BREAKER_EVENT, changeMessage);
            } else {
                CircuitBreaker.State culminationState = calculateResourceState();
                ResourceCircuitBreakerStateChangeMessage changeMessage =
                        new ResourceCircuitBreakerStateChangeMessage(breaker.getName(),
                                transition.getFromState(),
                                transition.getToState(),
                                culminationState);
                verticleMessenger.publish(VerticleTopic.RESOURCE_CIRCUIT_BREAKER_EVENT, changeMessage);
            }
        }
    }

    private CircuitBreaker.State calculateResourceState() {
        synchronized (calcStateLock) {
            int maxStateIndex = circuitBreakerMap.values().stream()
                    .filter(breaker -> breaker.getType() == TLCircuitBreakerType.RESOURCE)
                    .map(TLCircuitBreaker::getState)
                    .map(STATES::indexOf)
                    .mapToInt(Integer::intValue)
                    .max()
                    .orElse(0);

            return STATES.get(maxStateIndex);
        }
    }
}
