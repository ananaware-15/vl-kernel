package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.build.CircuitBreakerFactory;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.ConcurrentMap;

abstract class BaseCircuitBreakerRegistry {

    private static final String METRIC_NAME_TRANSITION = "circuitBreaker.%s.stateTransition";
    private static final String METRIC_NAME_OPEN = "circuitBreaker.%s.open";

    private final ConcurrentMap<String, TLCircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();
    private final ConcurrentMap<String, Timer.Sample> timers = Maps.newConcurrentMap();
    private final MetricRegistry metricRegistry;

    BaseCircuitBreakerRegistry(MetricRegistry metricRegistry) {
        this.metricRegistry = metricRegistry;
    }

    /**
     * Get the circuit breaker with the given name.  Will create a new circuit breaker if one does not exist.
     *
     * @param breakerName     - Circuit breaker name
     * @param targetInterface - Target interface, for special circuit breakers (can be null)
     * @param config          - Circuit breaker configuration
     * @param breakerType     - Circuit breaker type
     * @return TLCircuitBreaker
     */
    protected TLCircuitBreaker getCircuitBreaker(String breakerName,
                                                 Class<?> targetInterface,
                                                 TLCircuitBreakerConfig config,
                                                 TLCircuitBreakerType breakerType) {
        return circuitBreakerMap.computeIfAbsent(breakerName, ign -> {
            TLCircuitBreaker breaker = CircuitBreakerFactory
                    .createCircuitBreaker(breakerName, targetInterface, config, breakerType,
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
        String breakerName = breaker.getName();
        CircuitBreaker.StateTransition transition = event.getStateTransition();
        CircuitBreakerTransitionMessage changeMessage =
                new CircuitBreakerTransitionMessage(breakerName,
                        breaker.getType(),
                        transition.getFromState(),
                        transition.getToState());
        publishMessage(changeMessage);

        String displayName = formatDisplayName(breaker);
        Pair<String, String> tag = Pair.of("toState", transition.getToState().name());
        if ((transition.getToState() == CircuitBreaker.State.OPEN)
                && (transition.getFromState() == CircuitBreaker.State.CLOSED)) {
            // Circuit breaker opened, increment count and start timer
            metricRegistry.counter(String.format(METRIC_NAME_TRANSITION, displayName), tag).increment();
            timers.put(breakerName, Timer.start());
        } else if (transition.getToState() == CircuitBreaker.State.CLOSED) {
            // Circuit breaker has returned to closed state, increment count and record time
            metricRegistry.counter(String.format(METRIC_NAME_TRANSITION, displayName), tag).increment();
            Optional.ofNullable(timers.get(breakerName)).ifPresent(sample -> {
                Timer timer = metricRegistry.timer(String.format(METRIC_NAME_OPEN, displayName));
                sample.stop(timer);
                timers.remove(breakerName);
            });
        }
    }

    private String formatDisplayName(TLCircuitBreaker breaker) {
        // Display name might be a topic name, so convert all ":" to "_"
        return breaker.getDisplayName().replaceAll(":", "_");
    }
}
