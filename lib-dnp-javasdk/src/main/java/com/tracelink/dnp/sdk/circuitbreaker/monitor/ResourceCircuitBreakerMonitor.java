package com.tracelink.dnp.sdk.circuitbreaker.monitor;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.reactivex.Completable;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public class ResourceCircuitBreakerMonitor {
    private static final ResourceCircuitBreakerMonitor INSTANCE = new ResourceCircuitBreakerMonitor();

    private final AtomicBoolean initialized = new AtomicBoolean();
    private final VerticleMessenger messenger = new VerticleMessenger();
    private final Map<String, Boolean> circuitBreakerOpenMap = Maps.newConcurrentMap();

    public static ResourceCircuitBreakerMonitor getInstance() {
        return INSTANCE;
    }

    private ResourceCircuitBreakerMonitor() {
    }

    /**
     * Initialize the monitor.
     */
    public void init() {
        if (initialized.compareAndSet(false, true)) {
            messenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, this::onTransitionEvent);
            ResourceCircuitBreakerRegistry.getInstance().registerMessenger(messenger);
        }
    }

    /**
     * Test whether all resource breakers are healthy.
     *
     * @return True if all breakers are healthy; false otherwise
     */
    public boolean isHealthy() {
        return circuitBreakerOpenMap.values().stream().noneMatch(isOpen -> isOpen);
    }

    /**
     * Get the list of unhealthy breakers.
     *
     * @return List of unhealthy breakers
     */
    public List<String> getUnhealthy() {
        return circuitBreakerOpenMap.entrySet().stream()
                .filter(entry -> !entry.getValue())
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    private Completable onTransitionEvent(JsonObject data) {
        return Completable.fromAction(() -> {
            CircuitBreakerTransitionMessage message = CircuitBreakerTransitionMessage.fromData(data);
            circuitBreakerOpenMap.put(message.getCircuitBreakerName(),
                    message.getCurrentState() == CircuitBreaker.State.OPEN
                            || message.getCurrentState() == CircuitBreaker.State.FORCED_OPEN);
        });
    }
}
