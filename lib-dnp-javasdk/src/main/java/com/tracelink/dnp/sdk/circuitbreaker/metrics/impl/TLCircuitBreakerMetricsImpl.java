package com.tracelink.dnp.sdk.circuitbreaker.metrics.impl;

import com.google.common.util.concurrent.AtomicDouble;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.metrics.TLCircuitBreakerMetrics;
import com.tracelink.dnp.sdk.circuitbreaker.metrics.TLSnapshot;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.core.metrics.FixedSizeSlidingWindowMetrics;
import io.github.resilience4j.core.metrics.Metrics;
import io.github.resilience4j.core.metrics.SlidingTimeWindowMetrics;
import io.github.resilience4j.core.metrics.Snapshot;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;

import java.time.Clock;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToDoubleFunction;

public class TLCircuitBreakerMetricsImpl implements TLCircuitBreakerMetrics {

    private static final String METRIC_NAME_PREFIX = "circuitBreaker.%s.";
    private static final String METRIC_NAME_STATE = METRIC_NAME_PREFIX + "state";
    private static final String METRIC_NAME_OPEN = METRIC_NAME_PREFIX + "open";
    private static final String METRIC_NAME_TOTAL_OPEN = METRIC_NAME_PREFIX + "totalOpen";

    private static final String METRIC_NAME_TOTAL_CALLS = METRIC_NAME_PREFIX + "totalNumberCalls";
    private static final String METRIC_NAME_TOTAL_SUCCESS = METRIC_NAME_PREFIX + "totalSuccessfulCalls";
    private static final String METRIC_NAME_TOTAL_SLOW_SUCCESS = METRIC_NAME_PREFIX + "totalSlowSuccessfulCalls";
    private static final String METRIC_NAME_TOTAL_FAILED = METRIC_NAME_PREFIX + "totalFailedCalls";
    private static final String METRIC_NAME_TOTAL_SLOW_FAILED = METRIC_NAME_PREFIX + "totalSlowFailedCalls";
    private static final String METRIC_NAME_TOTAL_FAILURE_RATE = METRIC_NAME_PREFIX + "totalFailureRate";
    private static final String METRIC_NAME_TOTAL_SLOW_RATE = METRIC_NAME_PREFIX + "totalSlowCallRate";
    private static final String METRIC_NAME_TOTAL_DURATION = METRIC_NAME_PREFIX + "totalDuration";
    private static final String METRIC_NAME_TOTAL_AVG_DURATION = METRIC_NAME_PREFIX + "totalAverageDuration";
    private static final String METRIC_NAME_TOTAL_NOT_PERMITTED = METRIC_NAME_PREFIX + "totalNotPermittedCalls";

    private static final String METRIC_NAME_WINDOW_CALLS = METRIC_NAME_PREFIX + "windowNumberCalls";
    private static final String METRIC_NAME_WINDOW_SUCCESS = METRIC_NAME_PREFIX + "windowSuccessfulCalls";
    private static final String METRIC_NAME_WINDOW_SLOW_SUCCESS = METRIC_NAME_PREFIX + "windowSlowSuccessfulCalls";
    private static final String METRIC_NAME_WINDOW_FAILED = METRIC_NAME_PREFIX + "windowFailedCalls";
    private static final String METRIC_NAME_WINDOW_SLOW_FAILED = METRIC_NAME_PREFIX + "windowSlowFailedCalls";
    private static final String METRIC_NAME_WINDOW_FAILURE_RATE = METRIC_NAME_PREFIX + "windowFailureRate";
    private static final String METRIC_NAME_WINDOW_SLOW_RATE = METRIC_NAME_PREFIX + "windowSlowCallRate";
    private static final String METRIC_NAME_WINDOW_DURATION = METRIC_NAME_PREFIX + "windowDuration";
    private static final String METRIC_NAME_WINDOW_AVG_DURATION = METRIC_NAME_PREFIX + "windowAverageDuration";

    private static final String METRIC_NAME_STARTUP = METRIC_NAME_PREFIX + "startup";

    private final String name;
    private final MetricRegistry registry;
    private final Metrics windowMetrics;
    private final long slowCallDurationThresholdInNanos;
    private final AtomicDouble state;
    private final AtomicLong totalNumberOfCalls;
    private final AtomicLong totalSuccessfulCalls;
    private final AtomicLong totalSlowSuccessfulCalls;
    private final AtomicLong totalFailedCalls;
    private final AtomicLong totalSlowFailedCalls;
    private final AtomicLong totalNotPermittedCalls;
    private final AtomicLong totalDurationInMillis;
    private final AtomicDouble totalAverageDuration;
    private final AtomicDouble totalFailureRate;
    private final AtomicDouble totalSlowCallRate;
    private final Timer startupTimer;
    private final Timer totalOpenTimer;
    private final DistributionSummary openSummary;
    private final AtomicLong openStartTime = new AtomicLong();

    /**
     * Construct TLCircuitBreakerMetrics.
     *
     * @param circuitBreaker     - Circuit breaker
     * @param circuitBreakerType - Circuit breaker type
     * @param registry           - Metric registry
     * @param displayName        - Circuit breaker display name
     */
    public TLCircuitBreakerMetricsImpl(CircuitBreaker circuitBreaker,
                                       TLCircuitBreakerType circuitBreakerType,
                                       MetricRegistry registry,
                                       String displayName) {
        this.name = displayName.replaceAll(":", "_");
        this.registry = registry;

        CircuitBreakerConfig config = circuitBreaker.getCircuitBreakerConfig();
        if (config.getSlidingWindowType() == CircuitBreakerConfig.SlidingWindowType.COUNT_BASED) {
            this.windowMetrics = new FixedSizeSlidingWindowMetrics(config.getSlidingWindowSize());
        } else {
            this.windowMetrics = new SlidingTimeWindowMetrics(config.getSlidingWindowSize(), Clock.systemUTC());
        }

        Map<String, String> tags = Map.of(
                "probeType", circuitBreakerType.getName(),
                "name", displayName);
        this.slowCallDurationThresholdInNanos = config.getSlowCallDurationThreshold().toNanos();
        this.state = createGaugeMetric(registry, name, METRIC_NAME_STATE, tags);
        this.totalNumberOfCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_CALLS, tags);
        this.totalSuccessfulCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_SUCCESS, tags);
        this.totalSlowSuccessfulCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_SLOW_SUCCESS, tags);
        this.totalFailedCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_FAILED, tags);
        this.totalSlowFailedCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_SLOW_FAILED, tags);
        this.totalNotPermittedCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_NOT_PERMITTED, tags);
        this.totalDurationInMillis = createCountMetric(registry, name, METRIC_NAME_TOTAL_DURATION, tags);
        this.totalFailureRate = createGaugeMetric(registry, name, METRIC_NAME_TOTAL_FAILURE_RATE, tags);
        this.totalSlowCallRate = createGaugeMetric(registry, name, METRIC_NAME_TOTAL_SLOW_RATE, tags);
        this.totalAverageDuration = createGaugeMetric(registry, name, METRIC_NAME_TOTAL_AVG_DURATION, tags);

        createCountMetric(registry, name, METRIC_NAME_WINDOW_CALLS, tags, windowMetrics,
                m -> m.getSnapshot().getTotalNumberOfCalls());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_SUCCESS, tags, windowMetrics,
                m -> m.getSnapshot().getNumberOfSuccessfulCalls());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_SLOW_SUCCESS, tags, windowMetrics,
                m -> m.getSnapshot().getNumberOfSlowSuccessfulCalls());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_FAILED, tags, windowMetrics,
                m -> m.getSnapshot().getNumberOfFailedCalls());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_SLOW_FAILED, tags, windowMetrics,
                m -> m.getSnapshot().getNumberOfSlowFailedCalls());
        createGaugeMetric(registry, name, METRIC_NAME_WINDOW_FAILURE_RATE, tags, windowMetrics,
                m -> m.getSnapshot().getFailureRate());
        createGaugeMetric(registry, name, METRIC_NAME_WINDOW_SLOW_RATE, tags, windowMetrics,
                m -> m.getSnapshot().getSlowCallRate());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_DURATION, tags, windowMetrics,
                m -> m.getSnapshot().getTotalDuration().toMillis());
        createGaugeMetric(registry, name, METRIC_NAME_WINDOW_AVG_DURATION, tags, windowMetrics,
                m -> m.getSnapshot().getAverageDuration().toMillis());

        this.startupTimer = registry.timer(String.format(METRIC_NAME_STARTUP, name), tags);
        this.totalOpenTimer = registry.timer(String.format(METRIC_NAME_TOTAL_OPEN, name), tags);
        this.openSummary = registry.summary(String.format(METRIC_NAME_OPEN, name), tags);
    }

    /**
     * Records a successful call.
     *
     * @param duration     - Call duration
     * @param durationUnit - Call duration units
     */
    @Override
    public void recordSuccess(long duration, TimeUnit durationUnit) {
        if (durationUnit.toNanos(duration) > slowCallDurationThresholdInNanos) {
            totalSlowSuccessfulCalls.incrementAndGet();
            windowMetrics.record(duration, durationUnit, Metrics.Outcome.SLOW_SUCCESS);
        } else {
            windowMetrics.record(duration, durationUnit, Metrics.Outcome.SUCCESS);
        }

        totalSuccessfulCalls.incrementAndGet();
        recordCommon(duration, durationUnit);
    }

    /**
     * Records a failed call.
     *
     * @param duration     - Call duration
     * @param durationUnit - Call duration units
     */
    @Override
    public void recordError(long duration, TimeUnit durationUnit) {
        if (durationUnit.toNanos(duration) > slowCallDurationThresholdInNanos) {
            totalSlowFailedCalls.incrementAndGet();
            windowMetrics.record(duration, durationUnit, Metrics.Outcome.SLOW_ERROR);
        } else {
            windowMetrics.record(duration, durationUnit, Metrics.Outcome.ERROR);
        }

        totalFailedCalls.incrementAndGet();
        recordCommon(duration, durationUnit);
    }

    /**
     * Records that a call was not permitted by the circuit breaker.
     */
    @Override
    public void recordCallNotPermitted() {
        totalNotPermittedCalls.incrementAndGet();
    }

    @Override
    public TLSnapshot getTotalsSnapshot() {
        return TLSnapshot.builder()
                .withSuccessfulCalls(totalSuccessfulCalls.get())
                .withSlowSuccessfulCalls(totalSlowSuccessfulCalls.get())
                .withFailedCalls(totalFailedCalls.get())
                .withSlowFailedCalls(totalSlowFailedCalls.get())
                .withDurationInMillis(totalDurationInMillis.get())
                .build();
    }

    @Override
    public TLSnapshot getWindowSnapshot() {
        Snapshot snapshot = windowMetrics.getSnapshot();
        return TLSnapshot.builder()
                .withSuccessfulCalls(snapshot.getNumberOfSuccessfulCalls())
                .withSlowSuccessfulCalls(snapshot.getNumberOfSlowSuccessfulCalls())
                .withFailedCalls(snapshot.getNumberOfFailedCalls())
                .withSlowFailedCalls(snapshot.getNumberOfSlowFailedCalls())
                .withDurationInMillis(snapshot.getTotalDuration().toMillis())
                .build();
    }

    @Override
    public long getTotalNotPermittedCalls() {
        return totalNotPermittedCalls.get();
    }

    @Override
    public void recordStartup(Timer.Sample sample) {
        sample.stop(startupTimer);
    }

    @Override
    public void recordStartup(long amount, TimeUnit unit) {
        startupTimer.record(amount, unit);
    }

    @Override
    public void recordStateTransition(CircuitBreaker.State fromState, CircuitBreaker.State toState) {

        if (fromState == CircuitBreaker.State.CLOSED && toState == CircuitBreaker.State.OPEN) {
            openStartTime.set(System.currentTimeMillis());
        } else if (toState == CircuitBreaker.State.CLOSED) {
            long openTime = openStartTime.getAndSet(0);
            if (openTime > 0) {
                long duration = System.currentTimeMillis() - openTime;
                openSummary.record(duration);
                totalOpenTimer.record(duration, TimeUnit.MILLISECONDS);
            }
        }

        // Record state
        switch (toState) {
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

    @Override
    public String toString() {
        return new JsonObject()
                .put("state", state.longValue())
                .put("totalsSnapshot", getTotalsSnapshot().toString())
                .put("windowSnapshot", getWindowSnapshot().toString())
                .put("totalNotPermittedCalls", getTotalNotPermittedCalls())
                .toString();
    }

    @Override
    public void close() {
        registry.removeAll(String.format(METRIC_NAME_PREFIX, name));
    }

    private void recordCommon(long duration, TimeUnit durationUnit) {
        long numCalls = totalNumberOfCalls.incrementAndGet();
        long durationMs = totalDurationInMillis.updateAndGet(current -> current + durationUnit.toMillis(duration));
        long slowCalls = totalSlowSuccessfulCalls.get() + totalSlowFailedCalls.get();

        totalAverageDuration.set((double) durationMs / numCalls);
        totalFailureRate.set(totalFailedCalls.get() * 100.0 / numCalls);
        totalSlowCallRate.set(slowCalls * 100.0 / numCalls);
    }

    private static AtomicLong createCountMetric(MetricRegistry metricRegistry,
                                                String displayName,
                                                String nameFormat,
                                                Map<String, String> tags) {
        return metricRegistry.counter(String.format(nameFormat, displayName),
                new AtomicLong(),
                AtomicLong::doubleValue,
                tags);
    }

    private static void createCountMetric(MetricRegistry metricRegistry,
                                          String displayName,
                                          String nameFormat,
                                          Map<String, String> tags,
                                          Metrics windowMetrics,
                                          ToDoubleFunction<Metrics> function) {
        metricRegistry.counter(String.format(nameFormat, displayName),
                windowMetrics,
                function,
                tags);
    }

    private static AtomicDouble createGaugeMetric(MetricRegistry metricRegistry,
                                                  String displayName,
                                                  String nameFormat,
                                                  Map<String, String> tags) {
        return metricRegistry.gauge(String.format(nameFormat, displayName),
                new AtomicDouble(),
                AtomicDouble::doubleValue,
                tags);
    }

    private static void createGaugeMetric(MetricRegistry metricRegistry,
                                          String displayName,
                                          String nameFormat,
                                          Map<String, String> tags,
                                          Metrics windowMetrics,
                                          ToDoubleFunction<Metrics> function) {
        metricRegistry.gauge(String.format(nameFormat, displayName),
                windowMetrics,
                function,
                tags);
    }
}
