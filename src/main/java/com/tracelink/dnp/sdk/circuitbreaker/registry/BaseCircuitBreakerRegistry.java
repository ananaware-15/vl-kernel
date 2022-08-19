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

import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

abstract class BaseCircuitBreakerRegistry {

    private static final String METRIC_NAME_STATE = "circuitBreaker.%s.state";
    private static final String METRIC_NAME_OPEN = "circuitBreaker.%s.open";
    private static final String METRIC_NAME_TOTAL_OPEN = "circuitBreaker.%s.totalOpen";
    private static final String METRIC_NAME_NUM_SUCCESS = "circuitBreaker.%s.numberSuccessfulCalls";
    private static final String METRIC_NAME_NUM_SLOW_SUCCESS = "circuitBreaker.%s.numberSlowSuccessfulCalls";
    private static final String METRIC_NAME_NUM_FAILED = "circuitBreaker.%s.numberFailedCalls";
    private static final String METRIC_NAME_NUM_SLOW_FAILED = "circuitBreaker.%s.numberSlowFailedCalls";
    private static final String METRIC_NAME_NUM_NOT_PERMITTED = "circuitBreaker.%s.numberNotPermittedCalls";
    private static final String METRIC_NAME_FAILURE_RATE = "circuitBreaker.%s.failureRate";
    private static final String METRIC_NAME_SLOW_RATE = "circuitBreaker.%s.slowCallRate";

    private final ConcurrentMap<String, TLCircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();
    private final ConcurrentMap<String, AtomicInteger> states = Maps.newConcurrentMap();
    private final ConcurrentMap<String, Long> openStarts = Maps.newConcurrentMap();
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
        initMetrics(breaker);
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
        if ((transition.getToState() == CircuitBreaker.State.OPEN)
                && (transition.getFromState() == CircuitBreaker.State.CLOSED)) {
            // Circuit breaker opened
            openStarts.put(breakerName, System.currentTimeMillis());

        } else if (transition.getToState() == CircuitBreaker.State.CLOSED) {
            // Circuit breaker has returned to closed state, increment count and record time
            Optional.ofNullable(openStarts.get(breakerName)).ifPresent(startTime -> {
                long duration = System.currentTimeMillis() - startTime;
                metricRegistry.summary(String.format(METRIC_NAME_OPEN, displayName)).record(duration);
                metricRegistry.timer(String.format(METRIC_NAME_TOTAL_OPEN, displayName))
                        .record(duration, TimeUnit.MILLISECONDS);
                openStarts.remove(breakerName);
            });
        }

        setStateMetric(breakerName, displayName, transition.getToState());
    }

    private void initMetrics(TLCircuitBreaker breaker) {
        String displayName = formatDisplayName(breaker);
        metricRegistry.summary(String.format(METRIC_NAME_OPEN, displayName));
        metricRegistry.timer(String.format(METRIC_NAME_TOTAL_OPEN, displayName));
        setStateMetric(breaker.getName(), displayName, CircuitBreaker.State.CLOSED);

        metricRegistry.gauge(String.format(METRIC_NAME_NUM_SUCCESS, displayName), breaker,
                br -> br.getMetrics().getNumberOfSuccessfulCalls());
        metricRegistry.gauge(String.format(METRIC_NAME_NUM_SLOW_SUCCESS, displayName), breaker,
                br -> br.getMetrics().getNumberOfSlowSuccessfulCalls());
        metricRegistry.gauge(String.format(METRIC_NAME_NUM_FAILED, displayName), breaker,
                br -> br.getMetrics().getNumberOfFailedCalls());
        metricRegistry.gauge(String.format(METRIC_NAME_NUM_SLOW_FAILED, displayName), breaker,
                br -> br.getMetrics().getNumberOfSlowFailedCalls());
        metricRegistry.gauge(String.format(METRIC_NAME_NUM_NOT_PERMITTED, displayName), breaker,
                br -> br.getMetrics().getNumberOfNotPermittedCalls());
        metricRegistry.gauge(String.format(METRIC_NAME_FAILURE_RATE, displayName), breaker,
                br -> br.getMetrics().getFailureRate());
        metricRegistry.gauge(String.format(METRIC_NAME_SLOW_RATE, displayName), breaker,
                br -> br.getMetrics().getSlowCallRate());
    }

    private void setStateMetric(String breakerName, String displayName, CircuitBreaker.State cbState) {
        AtomicInteger state = states.computeIfAbsent(breakerName, ign ->
                metricRegistry.gauge(String.format(METRIC_NAME_STATE, displayName),
                        new AtomicInteger(), AtomicInteger::doubleValue));

        switch (cbState) {
            case OPEN:
            case FORCED_OPEN:
                state.set(2);
                break;
            case HALF_OPEN:
                state.set(1);
                break;
            default:
                state.set(0);
                break;
        }
    }

    private String formatDisplayName(TLCircuitBreaker breaker) {
        // Display name might be a topic name, so convert all ":" to "_"
        return breaker.getDisplayName().replaceAll(":", "_");
    }
}
