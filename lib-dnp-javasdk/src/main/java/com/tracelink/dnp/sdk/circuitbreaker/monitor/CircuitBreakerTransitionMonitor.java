package com.tracelink.dnp.sdk.circuitbreaker.monitor;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerUtils;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

public class CircuitBreakerTransitionMonitor {

    private final Map<String, CircuitBreakerTransitionMessage> transitionMessageMap = Maps.newConcurrentMap();

    // Using CopyOnWriteArrayList instead of Collections.synchronizedList() as the latter will lock on every
    // list.contains(), which is far more frequent than the add() or remove()
    private final List<String> monitorList = new CopyOnWriteArrayList<>();

    /**
     * Monitor the VerticleMessenger for circuit breaker transition events.
     *
     * @param messenger - Verticle messenger
     */
    public void monitorModule(VerticleMessenger messenger) {
        messenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, this::onTransitionEvent);
    }

    /**
     * Add a circuit breaker to the list of monitor.
     *
     * @param name - Health check name (name of the underlying circuit breaker)
     */
    public void addName(String name) {
        monitorList.add(name);
    }

    /**
     * Remove circuit breaker from the list of monitor.
     *
     * @param name - Health check name (name of the underlying circuit breaker)
     */
    public void removeName(String name) {
        monitorList.remove(name);
        transitionMessageMap.remove(name);
    }

    /**
     * Test whether all breakers are healthy.
     *
     * @return True if all breakers are healthy; false otherwise
     */
    public boolean isNoneOpen() {
        return transitionMessageMap.values().stream().noneMatch(CircuitBreakerTransitionMonitor::breakerOpen);
    }

    private Completable onTransitionEvent(JsonObject data) {
        return Maybe.just(data)
                .map(CircuitBreakerTransitionMessage::fromData)
                .filter(msg -> monitorList.contains(msg.getCircuitBreakerName()))
                .doOnSuccess(msg -> transitionMessageMap.put(msg.getCircuitBreakerName(), msg))
                .ignoreElement();
    }

    private static boolean breakerOpen(CircuitBreakerTransitionMessage message) {
        return CircuitBreakerUtils.isOpenState(message.getCurrentState());
    }
}
