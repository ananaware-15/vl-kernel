package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.build.CircuitBreakerFactory;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;
import io.reactivex.Completable;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

abstract class BaseCircuitBreakerRegistry {

    private static final String METRIC_NAME_STATE = "circuitBreaker.%s.state";
    private static final String METRIC_NAME_OPEN = "circuitBreaker.%s.open";
    private static final String METRIC_NAME_TOTAL_OPEN = "circuitBreaker.%s.totalOpen";

    private final ConcurrentMap<String, TLCircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();
    private final ConcurrentMap<String, AtomicInteger> states = Maps.newConcurrentMap();
    private final ConcurrentMap<String, Long> openStarts = Maps.newConcurrentMap();
    private final ConcurrentMap<String, CircuitBreakerTransitionMessage> transitionMessages = Maps.newConcurrentMap();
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
                    .createCircuitBreaker(breakerName, targetInterface, config, breakerType, metricRegistry,
                            (cb) -> removeCircuitBreaker(breakerName));
            return initializeCircuitBreaker(breaker);
        });
    }

    private void removeCircuitBreaker(String breakerName) {
        circuitBreakerMap.remove(breakerName);
    }

    protected Collection<TLCircuitBreaker> getAllBreakers() {
        return Lists.newArrayList(circuitBreakerMap.values());
    }

    protected Completable onBreakerTransition(JsonObject data) {
        return Completable.fromAction(() -> {
            CircuitBreakerTransitionMessage message = CircuitBreakerTransitionMessage.fromData(data);
            synchronized (transitionMessages) {
                transitionMessages.put(message.getCircuitBreakerName(), message);
                getAllBreakers().forEach(breaker -> breaker.notifyStateChange(message));
            }
        });
    }

    protected abstract void publishMessage(CircuitBreakerTransitionMessage message);

    private TLCircuitBreaker initializeCircuitBreaker(TLCircuitBreaker breaker) {
        initializeMetrics(breaker);
        breaker.getEventPublisher().onStateTransition(event -> handleStateTransition(breaker, event));

        Set<String> dependsOn = breaker.getDependsOn();
        synchronized (transitionMessages) {
            transitionMessages.entrySet().stream()
                    .filter(entry -> dependsOn.contains(entry.getKey()))
                    .map(Map.Entry::getValue)
                    .forEach(breaker::notifyStateChange);
        }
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

        setStateMetric(breakerName, displayName, breaker.getType(), transition.getToState());
    }

    private void initializeMetrics(TLCircuitBreaker breaker) {
        String displayName = formatDisplayName(breaker);
        Pair<String, String> tag = Pair.of("probeType", breaker.getType().getName());
        metricRegistry.summary(String.format(METRIC_NAME_OPEN, displayName), tag);
        metricRegistry.timer(String.format(METRIC_NAME_TOTAL_OPEN, displayName), tag);
        setStateMetric(breaker.getName(), displayName, breaker.getType(), CircuitBreaker.State.CLOSED);
    }

    private void setStateMetric(String breakerName,
                                String displayName,
                                TLCircuitBreakerType circuitBreakerType,
                                CircuitBreaker.State cbState) {
        Pair<String, String> tag = Pair.of("probeType", circuitBreakerType.getName());
        AtomicInteger state = states.computeIfAbsent(breakerName, ign ->
                metricRegistry.gauge(String.format(METRIC_NAME_STATE, displayName),
                        new AtomicInteger(), AtomicInteger::doubleValue, tag));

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
