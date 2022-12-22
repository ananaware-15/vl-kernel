package com.tracelink.dnp.sdk.health.check;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.reactivex.Completable;
import io.reactivex.Maybe;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

public class ModuleHealthCheckMonitor {

    private final Map<String, CircuitBreakerTransitionMessage> transitionMessageMap = Maps.newConcurrentMap();

    // Using CopyOnWriteArrayList instead of Collections.synchronizedList() as the latter will lock on every
    // list.contains(), which is far more frequent than the add() or remove()
    private final List<String> monitorList = new CopyOnWriteArrayList<>();

    /**
     * Construct ModuleCircuitBreakerMonitor.
     *
     * @param messenger - Verticle messenger
     */
    public ModuleHealthCheckMonitor(VerticleMessenger messenger) {
        messenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, this::onTransitionEvent);
    }

    /**
     * Add a health check to the list of name to monitor.
     *
     * @param name - Health check name (name of the underlying circuit breaker)
     */
    public void addHealthCheckToMonitor(String name) {
        monitorList.add(name);
    }

    /**
     * Remove a health check from the list of name to monitor.
     *
     * @param name - Health check name (name of the underlying circuit breaker)
     */
    public void removeHealthCheckToMonitor(String name) {
        monitorList.remove(name);
        transitionMessageMap.remove(name);
    }

    /**
     * Test whether all breakers are healthy.
     *
     * @return True if all breakers are healthy; false otherwise
     */
    public boolean isHealthy() {
        return transitionMessageMap.values().stream().noneMatch(ModuleHealthCheckMonitor::breakerOpen);
    }

    private Completable onTransitionEvent(JsonObject data) {
        return Maybe.just(data)
                .map(CircuitBreakerTransitionMessage::fromData)
                .filter(msg -> monitorList.contains(msg.getCircuitBreakerName()))
                .doOnSuccess(msg -> transitionMessageMap.put(msg.getCircuitBreakerName(), msg))
                .ignoreElement();
    }

    private static boolean breakerOpen(CircuitBreakerTransitionMessage message) {
        CircuitBreaker.State currentState = message.getCurrentState();
        return currentState == CircuitBreaker.State.FORCED_OPEN || currentState == CircuitBreaker.State.OPEN;
    }
}
