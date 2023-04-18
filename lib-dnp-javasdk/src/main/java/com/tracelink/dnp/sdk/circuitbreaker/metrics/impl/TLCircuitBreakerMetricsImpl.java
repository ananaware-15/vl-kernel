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
import org.apache.commons.lang3.tuple.Pair;

import java.time.Clock;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToDoubleFunction;

public class TLCircuitBreakerMetricsImpl implements TLCircuitBreakerMetrics {

    private static final String METRIC_NAME_PREFIX = "circuitBreaker.%s.";
    private static final String METRIC_NAME_STATE = "circuitBreaker.%s.state";
    private static final String METRIC_NAME_OPEN = "circuitBreaker.%s.open";
    private static final String METRIC_NAME_TOTAL_OPEN = "circuitBreaker.%s.totalOpen";

    private static final String METRIC_NAME_TOTAL_CALLS = "circuitBreaker.%s.totalNumberCalls";
    private static final String METRIC_NAME_TOTAL_SUCCESS = "circuitBreaker.%s.totalSuccessfulCalls";
    private static final String METRIC_NAME_TOTAL_SLOW_SUCCESS = "circuitBreaker.%s.totalSlowSuccessfulCalls";
    private static final String METRIC_NAME_TOTAL_FAILED = "circuitBreaker.%s.totalFailedCalls";
    private static final String METRIC_NAME_TOTAL_SLOW_FAILED = "circuitBreaker.%s.totalSlowFailedCalls";
    private static final String METRIC_NAME_TOTAL_FAILURE_RATE = "circuitBreaker.%s.totalFailureRate";
    private static final String METRIC_NAME_TOTAL_SLOW_RATE = "circuitBreaker.%s.totalSlowCallRate";
    private static final String METRIC_NAME_TOTAL_DURATION = "circuitBreaker.%s.totalDuration";
    private static final String METRIC_NAME_TOTAL_AVG_DURATION = "circuitBreaker.%s.totalAverageDuration";
    private static final String METRIC_NAME_TOTAL_NOT_PERMITTED = "circuitBreaker.%s.totalNotPermittedCalls";

    private static final String METRIC_NAME_WINDOW_CALLS = "circuitBreaker.%s.windowNumberCalls";
    private static final String METRIC_NAME_WINDOW_SUCCESS = "circuitBreaker.%s.windowSuccessfulCalls";
    private static final String METRIC_NAME_WINDOW_SLOW_SUCCESS = "circuitBreaker.%s.windowSlowSuccessfulCalls";
    private static final String METRIC_NAME_WINDOW_FAILED = "circuitBreaker.%s.windowFailedCalls";
    private static final String METRIC_NAME_WINDOW_SLOW_FAILED = "circuitBreaker.%s.windowSlowFailedCalls";
    private static final String METRIC_NAME_WINDOW_FAILURE_RATE = "circuitBreaker.%s.windowFailureRate";
    private static final String METRIC_NAME_WINDOW_SLOW_RATE = "circuitBreaker.%s.windowSlowCallRate";
    private static final String METRIC_NAME_WINDOW_DURATION = "circuitBreaker.%s.windowDuration";
    private static final String METRIC_NAME_WINDOW_AVG_DURATION = "circuitBreaker.%s.windowAverageDuration";

    private static final String METRIC_NAME_STARTUP = "circuitBreaker.%s.startup";

    private static final List<String> ALL_METRICS = List.of(METRIC_NAME_STATE, METRIC_NAME_OPEN, METRIC_NAME_TOTAL_OPEN,
            METRIC_NAME_TOTAL_CALLS, METRIC_NAME_TOTAL_SUCCESS, METRIC_NAME_TOTAL_SLOW_SUCCESS,
            METRIC_NAME_TOTAL_FAILED, METRIC_NAME_TOTAL_SLOW_FAILED, METRIC_NAME_TOTAL_FAILURE_RATE,
            METRIC_NAME_TOTAL_SLOW_RATE, METRIC_NAME_TOTAL_DURATION, METRIC_NAME_TOTAL_AVG_DURATION,
            METRIC_NAME_TOTAL_NOT_PERMITTED, METRIC_NAME_WINDOW_CALLS, METRIC_NAME_WINDOW_SUCCESS,
            METRIC_NAME_WINDOW_SLOW_SUCCESS, METRIC_NAME_WINDOW_FAILED, METRIC_NAME_WINDOW_SLOW_FAILED,
            METRIC_NAME_WINDOW_FAILURE_RATE, METRIC_NAME_WINDOW_SLOW_RATE, METRIC_NAME_WINDOW_DURATION,
            METRIC_NAME_WINDOW_AVG_DURATION, METRIC_NAME_STARTUP
    );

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
     * @param name               - Circuit breaker display name
     */
    public TLCircuitBreakerMetricsImpl(CircuitBreaker circuitBreaker,
                                       TLCircuitBreakerType circuitBreakerType,
                                       MetricRegistry registry,
                                       String name) {
        this.name = name;
        this.registry = registry;

        CircuitBreakerConfig config = circuitBreaker.getCircuitBreakerConfig();
        if (config.getSlidingWindowType() == CircuitBreakerConfig.SlidingWindowType.COUNT_BASED) {
            this.windowMetrics = new FixedSizeSlidingWindowMetrics(config.getSlidingWindowSize());
        } else {
            this.windowMetrics = new SlidingTimeWindowMetrics(config.getSlidingWindowSize(), Clock.systemUTC());
        }

        Pair<String, String> probeTypeTag = Pair.of("probeType", circuitBreakerType.getName());
        this.slowCallDurationThresholdInNanos = config.getSlowCallDurationThreshold().toNanos();
        this.state = createGaugeMetric(registry, name, METRIC_NAME_STATE, probeTypeTag);
        this.totalNumberOfCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_CALLS, probeTypeTag);
        this.totalSuccessfulCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_SUCCESS, probeTypeTag);
        this.totalSlowSuccessfulCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_SLOW_SUCCESS, probeTypeTag);
        this.totalFailedCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_FAILED, probeTypeTag);
        this.totalSlowFailedCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_SLOW_FAILED, probeTypeTag);
        this.totalNotPermittedCalls = createCountMetric(registry, name, METRIC_NAME_TOTAL_NOT_PERMITTED, probeTypeTag);
        this.totalDurationInMillis = createCountMetric(registry, name, METRIC_NAME_TOTAL_DURATION, probeTypeTag);
        this.totalFailureRate = createGaugeMetric(registry, name, METRIC_NAME_TOTAL_FAILURE_RATE, probeTypeTag);
        this.totalSlowCallRate = createGaugeMetric(registry, name, METRIC_NAME_TOTAL_SLOW_RATE, probeTypeTag);
        this.totalAverageDuration = createGaugeMetric(registry, name, METRIC_NAME_TOTAL_AVG_DURATION, probeTypeTag);

        createCountMetric(registry, name, METRIC_NAME_WINDOW_CALLS, probeTypeTag, windowMetrics,
                m -> m.getSnapshot().getTotalNumberOfCalls());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_SUCCESS, probeTypeTag, windowMetrics,
                m -> m.getSnapshot().getNumberOfSuccessfulCalls());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_SLOW_SUCCESS, probeTypeTag, windowMetrics,
                m -> m.getSnapshot().getNumberOfSlowSuccessfulCalls());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_FAILED, probeTypeTag, windowMetrics,
                m -> m.getSnapshot().getNumberOfFailedCalls());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_SLOW_FAILED, probeTypeTag, windowMetrics,
                m -> m.getSnapshot().getNumberOfSlowFailedCalls());
        createGaugeMetric(registry, name, METRIC_NAME_WINDOW_FAILURE_RATE, probeTypeTag, windowMetrics,
                m -> m.getSnapshot().getFailureRate());
        createGaugeMetric(registry, name, METRIC_NAME_WINDOW_SLOW_RATE, probeTypeTag, windowMetrics,
                m -> m.getSnapshot().getSlowCallRate());
        createCountMetric(registry, name, METRIC_NAME_WINDOW_DURATION, probeTypeTag, windowMetrics,
                m -> m.getSnapshot().getTotalDuration().toMillis());
        createGaugeMetric(registry, name, METRIC_NAME_WINDOW_AVG_DURATION, probeTypeTag, windowMetrics,
                m -> m.getSnapshot().getAverageDuration().toMillis());

        this.startupTimer = registry.timer(String.format(METRIC_NAME_STARTUP, name), probeTypeTag);
        this.totalOpenTimer = registry.timer(String.format(METRIC_NAME_TOTAL_OPEN, name), probeTypeTag);
        this.openSummary = registry.summary(String.format(METRIC_NAME_OPEN, name), probeTypeTag);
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
        //ALL_METRICS.stream().map(metric -> String.format(metric, name)).forEach(registry::remove);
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
                                                Pair<String, String> probeTypeTag) {
        return metricRegistry.counter(String.format(nameFormat, displayName),
                new AtomicLong(),
                AtomicLong::doubleValue,
                probeTypeTag);
    }

    private static void createCountMetric(MetricRegistry metricRegistry,
                                          String displayName,
                                          String nameFormat,
                                          Pair<String, String> probeTypeTag,
                                          Metrics windowMetrics,
                                          ToDoubleFunction<Metrics> function) {
        metricRegistry.counter(String.format(nameFormat, displayName),
                windowMetrics,
                function,
                probeTypeTag);
    }

    private static AtomicDouble createGaugeMetric(MetricRegistry metricRegistry,
                                                  String displayName,
                                                  String nameFormat,
                                                  Pair<String, String> probeTypeTag) {
        return metricRegistry.gauge(String.format(nameFormat, displayName),
                new AtomicDouble(),
                AtomicDouble::doubleValue,
                probeTypeTag);
    }

    private static void createGaugeMetric(MetricRegistry metricRegistry,
                                          String displayName,
                                          String nameFormat,
                                          Pair<String, String> probeTypeTag,
                                          Metrics windowMetrics,
                                          ToDoubleFunction<Metrics> function) {
        metricRegistry.gauge(String.format(nameFormat, displayName),
                windowMetrics,
                function,
                probeTypeTag);
    }
}
