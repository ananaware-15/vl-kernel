package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.build.TLCircuitBreakerBuilder;
import com.tracelink.dnp.sdk.circuitbreaker.metrics.TLCircuitBreakerMetrics;
import com.tracelink.dnp.sdk.circuitbreaker.metrics.impl.TLCircuitBreakerMetricsImpl;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.utils.functional.Try;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnFailureRateExceededEvent;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnSlowCallRateExceededEvent;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerOnStateTransitionEvent;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vavr.CheckedFunction0;
import org.apache.commons.collections4.SetUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.Closeable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class TLCircuitBreaker implements Closeable {

    private static final Pattern DISPLAY_NAME_PATTERN = Pattern.compile("(\\w+)(Client(Rx)?)");
    private static final List<CircuitBreaker.State> STATES = List.of(
            CircuitBreaker.State.CLOSED, CircuitBreaker.State.HALF_OPEN,
            CircuitBreaker.State.OPEN, CircuitBreaker.State.FORCED_OPEN);

    protected final CircuitBreaker circuitBreaker;
    private final TLCircuitBreakerType type;
    private final ContextLogger logger;
    private final Set<String> dependsOn;
    private final Consumer<TLCircuitBreaker> closeCallback;
    private final String displayName;
    private final ConcurrentMap<String, CircuitBreaker.State> dependencyStates = Maps.newConcurrentMap();
    private final AtomicReference<ScheduledFuture<?>> autoTransition = new AtomicReference<>();
    private final TLCircuitBreakerMetrics circuitBreakerMetrics;
    private boolean isClosed = false;

    /**
     * Construct a TLCircuitBreaker.
     *
     * @param builder - Circuit breaker builder
     */
    public TLCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        this.circuitBreaker = createCircuitBreaker(builder.getName(),
                builder.getConfig().toResilience4jConfigBuilder());
        this.type = builder.getType();
        this.logger = builder.getLogger();
        this.dependsOn = SetUtils.emptyIfNull(builder.getDependsOn());
        this.closeCallback = builder.getCloseCallback();
        this.displayName = getDisplayNameInternal(circuitBreaker.getName());

        var metricRegistry = builder.getMetricRegistry();
        if (Objects.nonNull(metricRegistry) && metricRegistry.isInitialised()) {
            // Setup metrics
            logger.info("Circuit Breaker [{}] initialize metrics [{}]", getName(), displayName);
            this.circuitBreakerMetrics = new TLCircuitBreakerMetricsImpl(circuitBreaker,
                    builder.getType(), metricRegistry, displayName);
        } else {
            // Setup metrics
            logger.info("Circuit Breaker [{}] skipping metrics initialization [{}]", getName(), displayName);
            this.circuitBreakerMetrics = null;
        }

        setupEventPublisherLogs(builder.getName());

        long waitDuration = builder.getConfig().getMaxWaitDurationInHalfOpenStateMs();
        if (waitDuration > 0) {
            circuitBreaker.getEventPublisher().onStateTransition(evt -> {
                if (evt.getStateTransition().getToState() == CircuitBreaker.State.HALF_OPEN) {
                    // Schedule an auto-transition
                    setupAutoTransition(waitDuration);
                } else if (evt.getStateTransition().getFromState() == CircuitBreaker.State.HALF_OPEN) {
                    // Moving away from HALF_OPEN state, cancel the auto-transition task if it exists
                    cancelAutoTransition();
                }
            });
        }
    }

    /**
     * Close the circuit breaker.
     */
    public void close() {
        circuitBreaker.reset();
        Optional.ofNullable(circuitBreakerMetrics)
                .ifPresent(TLCircuitBreakerMetrics::close);
        closeCallback.accept(this);
        isClosed = true;
        logger.info("Closed circuit breaker [{}]", getName());
    }

    /**
     * Get whether the circuit breaker has been closed.
     *
     * @return True if closed; false otherwise
     */
    public boolean isClosed() {
        return isClosed;
    }

    /**
     * Returns the name of this CircuitBreaker.
     *
     * @return CircuitBreaker name
     */
    public String getName() {
        return circuitBreaker.getName();
    }

    /**
     * Returns the display name of this CircuitBreaker.
     *
     * @return CircuitBreaker display name
     */
    public String getDisplayName() {
        return displayName;
    }

    /**
     * Returns the type of this CircuitBreaker.
     *
     * @return CircuitBreaker type
     */
    public TLCircuitBreakerType getType() {
        return type;
    }

    /**
     * Returns the logger of this CircuitBreaker.
     *
     * @return ContextLogger
     */
    public ContextLogger getLogger() {
        return logger;
    }

    /**
     * Returns the names of breakers this breaker depends upon.
     *
     * @return DependsOn set
     */
    public Set<String> getDependsOn() {
        return dependsOn;
    }

    /**
     * Returns the state of this CircuitBreaker.
     *
     * @return CircuitBreaker state
     */
    public CircuitBreaker.State getState() {
        return circuitBreaker.getState();
    }

    /**
     * Returns the metrics of this CircuitBreaker.
     *
     * @return CircuitBreaker metrics
     */
    public TLCircuitBreakerMetrics getMetrics() {
        return circuitBreakerMetrics;
    }

    /**
     * Notify the CircuitBreaker of a transition event.
     *
     * @param message - Transition message
     */
    public void notifyStateChange(CircuitBreakerTransitionMessage message) {
        notifyStateChange(message, logger);
    }

    /**
     * Notify the CircuitBreaker of a transition event.
     *
     * @param message       - Transition message
     * @param contextLogger - Context logger to use
     */
    public void notifyStateChange(CircuitBreakerTransitionMessage message, ContextLogger contextLogger) {
        String name = message.getCircuitBreakerName();
        if (dependsOn.contains(name)) {
            dependencyStates.put(name, message.getCurrentState());

            int maxDependencyStateIndex = Lists.newArrayList(dependencyStates.values()).stream()
                    .map(STATES::indexOf)
                    .mapToInt(Integer::intValue)
                    .max()
                    .orElse(0);

            int currentStateIndex = STATES.indexOf(circuitBreaker.getState());
            contextLogger.info(() -> String.format("Circuit Breaker [%s] Notify state change, "
                            + "state=%s stateIdx=%d depStateIdx=%d msg=%s states=%s",
                    getName(), getState(), currentStateIndex, maxDependencyStateIndex, message, dependencyStates));
            if ((maxDependencyStateIndex > currentStateIndex) || (getState() == CircuitBreaker.State.FORCED_OPEN)) {
                setStateSafe(STATES.get(maxDependencyStateIndex), name);
            }
        }
    }

    /**
     * Get the reasons why this CircuitBreaker is OPEN.
     *
     * @return Failure reasons
     */
    public List<String> getFailureReasons() {
        List<String> failures = Lists.newArrayList(dependencyStates.entrySet()).stream()
                .filter(entry -> CircuitBreakerUtils.isOpenState(entry.getValue()))
                .map(Map.Entry::getKey)
                .map(TLCircuitBreaker::getDisplayNameInternal)
                .collect(Collectors.toList());

        if (failures.isEmpty()) {
            failures.add(this.getDisplayName());
        }

        return failures;
    }

    /**
     * Execute a Single supplier in the context of the circuit breaker.
     *
     * @param supplier - Supplier to execute
     * @return Supplier result
     */
    public Single<?> executeSingle(Supplier<Single<?>> supplier) {
        return Completable.fromAction(circuitBreaker::acquirePermission)
                .doOnError(this::onAcquirePermissionFailure)
                .andThen(Single.fromCallable(circuitBreaker::getCurrentTimestamp))
                .flatMap(start -> supplier.get()
                        .doOnEvent((res, ex) -> onExecuteEvent(start, res, ex)));
    }

    /**
     * Execute a Maybe supplier in the context of the circuit breaker.
     *
     * @param supplier - Supplier to execute
     * @return Supplier result
     */
    public Maybe<?> executeMaybe(Supplier<Maybe<?>> supplier) {
        return Completable.fromAction(circuitBreaker::acquirePermission)
                .doOnError(this::onAcquirePermissionFailure)
                .andThen(Maybe.fromCallable(circuitBreaker::getCurrentTimestamp))
                .flatMap(start -> supplier.get()
                        .doOnEvent((res, ex) -> onExecuteEvent(start, res, ex)));
    }

    /**
     * Execute a Completable supplier in the context of the circuit breaker.
     *
     * @param supplier - Supplier to execute
     * @return Supplier result
     */
    public Completable executeCompletable(Supplier<Completable> supplier) {
        return Completable.fromAction(circuitBreaker::acquirePermission)
                .doOnError(this::onAcquirePermissionFailure)
                .andThen(Single.fromCallable(circuitBreaker::getCurrentTimestamp))
                .flatMapCompletable(start -> supplier.get()
                        .doOnEvent(ex -> onExecuteEvent(start, null, ex)));
    }

    /**
     * Records a successful call.
     *
     * @param duration     - The elapsed time duration of the call
     * @param durationUnit - The duration unit
     */
    public void onSuccess(long duration, TimeUnit durationUnit) {
        circuitBreaker.onSuccess(duration, durationUnit);
        if (Objects.nonNull(circuitBreakerMetrics)) {
            circuitBreakerMetrics.recordSuccess(duration, durationUnit);
        }
    }

    /**
     * Records a successful call with a result.
     *
     * @param duration     - The elapsed time duration of the call
     * @param durationUnit - The duration unit
     * @param result       - The call result
     */
    public void onResult(long duration, TimeUnit durationUnit, Object result) {
        circuitBreaker.onResult(duration, durationUnit, result);
        if (Objects.nonNull(circuitBreakerMetrics)) {
            circuitBreakerMetrics.recordSuccess(duration, durationUnit);
        }
    }

    /**
     * Records a failed call. This method must be invoked when a call failed.
     *
     * @param duration     - The elapsed time duration of the call
     * @param durationUnit - The duration unit
     * @param throwable    - The throwable which must be recorded
     */
    public void onError(long duration, TimeUnit durationUnit, Throwable throwable) {
        circuitBreaker.onError(duration, durationUnit, throwable);
        if (Objects.nonNull(circuitBreakerMetrics)) {
            circuitBreakerMetrics.recordError(duration, durationUnit);
        }
    }

    /**
     * Returns an EventPublisher which can be used to register event consumers.
     *
     * @return an EventPublisher
     */
    public CircuitBreaker.EventPublisher getEventPublisher() {
        return circuitBreaker.getEventPublisher();
    }

    /**
     * Returns a supplier which is decorated by a CircuitBreaker.
     *
     * @param supplier - The original supplier
     * @param <T>      - The type of results supplied by this supplier
     * @return A supplier which is decorated by a CircuitBreaker
     */
    public <T> CheckedFunction0<T> decorateCheckedSupplier(CheckedFunction0<T> supplier) {
        return CircuitBreaker.decorateCheckedSupplier(circuitBreaker, supplier);
    }

    /**
     * Transitions the state machine to CLOSED state. This call is idempotent and will not have
     * any effect if the state machine is already in CLOSED state.
     * <p>
     * Should only be used, when you want to force a state transition. State transition are normally
     * done internally.
     */
    public void transitionToClosedState() {
        circuitBreaker.transitionToClosedState();
    }

    /**
     * Transitions the state machine to a FORCED_OPEN state,  stopping state transition, metrics and
     * event publishing. This call is idempotent and will not have any effect if the state machine
     * is already in FORCED_OPEN state.
     * <p>
     * Should only be used, when you want to disable the circuit breaker allowing no call to pass.
     * To recover from this state you must force a new state transition
     */
    public void transitionToForcedOpenState() {
        circuitBreaker.transitionToForcedOpenState();
    }

    /**
     * Create the underlying CircuitBreaker.
     *
     * @param name          - The name of the CircuitBreaker
     * @param configBuilder - A custom CircuitBreaker configuration builder
     * @return a CircuitBreaker with a custom CircuitBreaker configuration
     */
    protected CircuitBreaker createCircuitBreaker(String name, CircuitBreakerConfig.Builder configBuilder) {
        return CircuitBreaker.of(name, configBuilder.build());
    }

    private void setupEventPublisherLogs(String breakerName) {
        circuitBreaker.getEventPublisher()
                .onStateTransition(event -> logger.info(formatEvent(breakerName, event)))
                .onFailureRateExceeded(event -> logger.warn(formatEvent(breakerName, event)))
                .onSlowCallRateExceeded(event -> logger.warn(formatEvent(breakerName, event)));
    }

    private void setupAutoTransition(long waitDuration) {
        logger.debug("Circuit Breaker [{}] setup auto transition for {} ms", getName(), waitDuration);
        CircuitBreakerSchedulerFactory schedulerFactory = CircuitBreakerSchedulerFactory.getInstance();
        ScheduledExecutorService executorService = schedulerFactory.getScheduler();
        ScheduledFuture<?> future =
                executorService.schedule(this::performAutoTransition, waitDuration, TimeUnit.MILLISECONDS);
        autoTransition.set(future);
    }

    private void performAutoTransition() {
        CircuitBreaker.State state = CircuitBreaker.State.CLOSED;
        logger.info("Circuit Breaker [{}] stuck HALF_OPEN, transitioning to {}", getName(), state);
        setStateSafe(state, "AutoTransition");
    }

    private void cancelAutoTransition() {
        ScheduledFuture<?> future = autoTransition.getAndSet(null);
        if (future != null && !future.isDone()) {
            logger.debug("Circuit Breaker [{}] cancelling auto transition", getName());
            future.cancel(true);
        }
    }

    /**
     * Safely change the state of the circuit breaker.
     *
     * @param state          - New circuit breaker state
     * @param dependencyName - The name of the dependency that caused the state transition
     */
    private void setStateSafe(CircuitBreaker.State state, String dependencyName) {
        Try.run(() -> {
            if (circuitBreaker.getState() == state) {
                // Nothing to do
                return;
            }

            switch (state) {
                case DISABLED:
                    circuitBreaker.transitionToDisabledState();
                    break;

                case METRICS_ONLY:
                    circuitBreaker.transitionToMetricsOnlyState();
                    break;

                case CLOSED:
                    circuitBreaker.transitionToClosedState();
                    break;

                case OPEN:
                    circuitBreaker.transitionToOpenState();
                    break;

                case FORCED_OPEN:
                    circuitBreaker.transitionToForcedOpenState();
                    break;

                case HALF_OPEN:
                    circuitBreaker.transitionToHalfOpenState();
                    break;

                default:
                    // Do nothing (checkstyle)
                    break;
            }

            logger.info("Circuit Breaker [{}] explicit state transition due to [{}] transitioning to [{}]",
                    getName(), dependencyName, state);
        }).onFailure(ex -> logger.warn("Failed to change state of circuit breaker: " + getName(), ex));
    }

    private void onExecuteEvent(long start, Object result, Throwable error) {
        long duration = circuitBreaker.getCurrentTimestamp() - start;
        TimeUnit durationUnit = circuitBreaker.getTimestampUnit();
        if (Objects.isNull(error)) {
            onResult(duration, durationUnit, result);
        } else {
            onError(duration, durationUnit, error);
        }
    }

    private void onAcquirePermissionFailure(Throwable ex) {
        if (ex instanceof CallNotPermittedException) {
            Optional.ofNullable(circuitBreakerMetrics).ifPresent(TLCircuitBreakerMetrics::recordCallNotPermitted);
        }
    }

    public static TLCircuitBreakerBuilder<?> builder() {
        return new TLCircuitBreakerBuilder<>();
    }

    private static String getDisplayNameInternal(String name) {
        if (name.contains(".")) {
            String[] parts = name.split("\\.");
            name = parts[parts.length - 1];

            Matcher matcher = DISPLAY_NAME_PATTERN.matcher(name);
            String displayName = matcher.find() ? matcher.group(1).toLowerCase() : name;
            if (displayName.regionMatches(true, 0, "TL", 0, 2) && !displayName.equals("tldb")) {
                displayName = StringUtils.uncapitalize(displayName.substring(2));
            }
            return displayName;
        } else {
            return name;
        }
    }

    private static String formatEvent(String breakerName, CircuitBreakerOnStateTransitionEvent event) {
        return formatEventBase(breakerName, event)
                + event.getStateTransition().getFromState().name()
                + " -> "
                + event.getStateTransition().getToState().name();
    }

    private static String formatEvent(String breakerName, CircuitBreakerOnFailureRateExceededEvent event) {
        return formatEventBase(breakerName, event) + "rate: " + event.getFailureRate();
    }

    private static String formatEvent(String breakerName, CircuitBreakerOnSlowCallRateExceededEvent event) {
        return formatEventBase(breakerName, event) + "rate: " + event.getSlowCallRate();
    }

    private static String formatEventBase(String breakerName, CircuitBreakerEvent event) {
        return String.format("Circuit Breaker Event %s [%s] : ", event.getEventType().name(), breakerName);
    }
}
