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

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;

import static com.tracelink.dnp.sdk.pubsub.messages.MessageHelper.getPublishTimestamp;

abstract class BaseCircuitBreakerRegistry {

    private final ConcurrentMap<String, TLCircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();
    private final ConcurrentMap<String, CircuitBreakerTransitionMessage> transitionMessages = Maps.newConcurrentMap();
    private final MetricRegistry metricRegistry;

    BaseCircuitBreakerRegistry(MetricRegistry metricRegistry) {
        this.metricRegistry = metricRegistry;
    }

    public MetricRegistry getMetricRegistry() {
        return metricRegistry;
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
                CircuitBreakerTransitionMessage existing = transitionMessages.get(message.getCircuitBreakerName());
                boolean notify = Objects.isNull(existing)
                        || (getPublishTimestamp(message) >= getPublishTimestamp(existing));
                if (notify) {
                    transitionMessages.put(message.getCircuitBreakerName(), message);
                    getAllBreakers().forEach(breaker -> breaker.notifyStateChange(message));
                }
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
        CircuitBreaker.StateTransition transition = event.getStateTransition();
        CircuitBreakerTransitionMessage changeMessage =
                new CircuitBreakerTransitionMessage(breaker.getName(),
                        breaker.getType(),
                        transition.getFromState(),
                        transition.getToState());
        publishMessage(changeMessage);

        breaker.getMetrics().recordStateTransition(transition.getFromState(), transition.getToState());
    }

    private void initializeMetrics(TLCircuitBreaker breaker) {
        breaker.getMetrics().recordStateTransition(CircuitBreaker.State.CLOSED, CircuitBreaker.State.CLOSED);
    }
}
