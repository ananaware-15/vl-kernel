package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.build.CircuitBreakerFactory;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;
import io.reactivex.Completable;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.tracelink.dnp.common.pubsub.MessageHelper.getSequenceNumber;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INITIAL_LP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.LOGGER_OWNER_ID;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.STARTUP_DATASPACE;

abstract class BaseCircuitBreakerRegistry {

    protected final ContextLogger logger;
    private final ConcurrentMap<String, TLCircuitBreaker> circuitBreakerMap = Maps.newConcurrentMap();
    private final ConcurrentMap<String, CircuitBreakerTransitionMessage> transitionMessages = Maps.newConcurrentMap();
    private final Object transitionMessagesLock = new Object();
    private final MetricRegistry metricRegistry;
    private final CircuitBreakerFactory circuitBreakerFactory;

    BaseCircuitBreakerRegistry(ModuleContext moduleContext, MetricRegistry metricRegistry) {
        this.logger = Utils.createLogger(STARTUP_DATASPACE, "circuit-breaker-transition", LOGGER_OWNER_ID,
                getClass(), INITIAL_LP, moduleContext);
        this.metricRegistry = metricRegistry;
        this.circuitBreakerFactory = new CircuitBreakerFactory(moduleContext, metricRegistry);
    }

    public MetricRegistry getMetricRegistry() {
        return metricRegistry;
    }

    protected void close() {
        circuitBreakerMap.values().forEach(TLCircuitBreaker::close);
        circuitBreakerMap.clear();
        transitionMessages.clear();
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
            TLCircuitBreaker breaker = circuitBreakerFactory
                    .createCircuitBreaker(breakerName, targetInterface, config, breakerType,
                            (cb) -> removeCircuitBreaker(breakerName));
            return initializeCircuitBreaker(breaker);
        });
    }

    protected Optional<TLCircuitBreaker> getCircuitBreakerIfPresent(String breakerName) {
        return Optional.ofNullable(circuitBreakerMap.get(breakerName));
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
            ContextLogger childLogger = logger.createChildLogger();
            synchronized (transitionMessagesLock) {
                AtomicBoolean notify = new AtomicBoolean(false);
                transitionMessages.compute(message.getCircuitBreakerName(), (name, existing) -> {
                    boolean isNewer = getSequenceNumber(message) > getSequenceNumber(existing);
                    childLogger.info("Circuit Breaker Transition [{}] : seq0:[{}] seq1:[{}] {}",
                            isNewer, getSequenceNumber(existing), getSequenceNumber(message), data);
                    notify.set(isNewer);
                    return isNewer ? message : existing;
                });

                if (notify.get()) {
                    getAllBreakers().forEach(breaker -> breaker.notifyStateChange(message, childLogger));
                }
            }
        });
    }

    protected abstract void publishMessage(CircuitBreakerTransitionMessage message);

    private TLCircuitBreaker initializeCircuitBreaker(TLCircuitBreaker breaker) {
        initializeMetrics(breaker);
        breaker.getEventPublisher().onStateTransition(event -> handleStateTransition(breaker, event));

        Set<String> dependsOn = breaker.getDependsOn();
        synchronized (transitionMessagesLock) {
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

        logger.info("Transition for Circuit Breaker [{}] : {}", breaker.getName(), changeMessage);
        Optional.ofNullable(breaker.getMetrics())
                .ifPresent(metrics ->
                        metrics.recordStateTransition(transition.getFromState(), transition.getToState()));
        publishMessage(changeMessage);
    }

    private void initializeMetrics(TLCircuitBreaker breaker) {
        Optional.ofNullable(breaker.getMetrics())
                .ifPresent(metrics ->
                        metrics.recordStateTransition(CircuitBreaker.State.CLOSED, CircuitBreaker.State.CLOSED));
    }
}
