package com.tracelink.dnp.sdk.circuitbreaker.monitor;

import com.google.common.util.concurrent.AtomicDouble;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerMetrics;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.utils.parser.Json;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.core.metrics.FixedSizeSlidingWindowMetrics;
import io.github.resilience4j.core.metrics.Metrics;
import io.github.resilience4j.core.metrics.SlidingTimeWindowMetrics;
import io.github.resilience4j.core.metrics.Snapshot;

import java.time.Clock;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class TLCircuitBreakerMetricsImpl implements TLCircuitBreakerMetrics {

    private static final String METRIC_NAME_TOTAL_CALLS = "circuitBreaker.%s.totalNumberCalls";
    private static final String METRIC_NAME_NUM_SUCCESS = "circuitBreaker.%s.numberSuccessfulCalls";
    private static final String METRIC_NAME_NUM_SLOW_SUCCESS = "circuitBreaker.%s.numberSlowSuccessfulCalls";
    private static final String METRIC_NAME_NUM_FAILED = "circuitBreaker.%s.numberFailedCalls";
    private static final String METRIC_NAME_NUM_SLOW_FAILED = "circuitBreaker.%s.numberSlowFailedCalls";
    private static final String METRIC_NAME_NUM_NOT_PERMITTED = "circuitBreaker.%s.numberNotPermittedCalls";
    private static final String METRIC_NAME_FAILURE_RATE = "circuitBreaker.%s.failureRate";
    private static final String METRIC_NAME_SLOW_RATE = "circuitBreaker.%s.slowCallRate";

    private final Metrics windowMetrics;
    private final long slowCallDurationThresholdInNanos;
    private final AtomicLong totalNumberOfCalls;
    private final AtomicLong numberOfSuccessfulCalls;
    private final AtomicLong numberOfSlowSuccessfulCalls;
    private final AtomicLong numberOfFailedCalls;
    private final AtomicLong numberOfSlowFailedCalls;
    private final AtomicLong numberOfNotPermittedCalls;
    private final AtomicDouble failureRate;
    private final AtomicDouble slowCallRate;

    /**
     * Construct TLCircuitBreakerMetrics.
     *
     * @param circuitBreaker - Circuit breaker
     * @param metricRegistry - Metric registry
     * @param displayName    - Circuit breaker display name
     */
    public TLCircuitBreakerMetricsImpl(CircuitBreaker circuitBreaker,
                                       MetricRegistry metricRegistry,
                                       String displayName) {

        CircuitBreakerConfig config = circuitBreaker.getCircuitBreakerConfig();
        if (config.getSlidingWindowType() == CircuitBreakerConfig.SlidingWindowType.COUNT_BASED) {
            this.windowMetrics = new FixedSizeSlidingWindowMetrics(config.getSlidingWindowSize());
        } else {
            this.windowMetrics = new SlidingTimeWindowMetrics(config.getSlidingWindowSize(), Clock.systemUTC());
        }

        this.slowCallDurationThresholdInNanos = config.getSlowCallDurationThreshold().toNanos();
        this.totalNumberOfCalls = createGauge(metricRegistry, displayName, METRIC_NAME_TOTAL_CALLS);
        this.numberOfSuccessfulCalls = createGauge(metricRegistry, displayName, METRIC_NAME_NUM_SUCCESS);
        this.numberOfSlowSuccessfulCalls = createGauge(metricRegistry, displayName, METRIC_NAME_NUM_SLOW_SUCCESS);
        this.numberOfFailedCalls = createGauge(metricRegistry, displayName, METRIC_NAME_NUM_FAILED);
        this.numberOfSlowFailedCalls = createGauge(metricRegistry, displayName, METRIC_NAME_NUM_SLOW_FAILED);
        this.numberOfNotPermittedCalls = createGauge(metricRegistry, displayName, METRIC_NAME_NUM_NOT_PERMITTED);
        this.failureRate = createDoubleGauge(metricRegistry, displayName, METRIC_NAME_FAILURE_RATE);
        this.slowCallRate = createDoubleGauge(metricRegistry, displayName, METRIC_NAME_SLOW_RATE);
    }

    /**
     * Records a successful call.
     *
     * @param duration     - Call duration
     * @param durationUnit - Call duration units
     */
    public void onSuccess(long duration, TimeUnit durationUnit) {
        if (durationUnit.toNanos(duration) > slowCallDurationThresholdInNanos) {
            numberOfSlowSuccessfulCalls.incrementAndGet();
            windowMetrics.record(duration, durationUnit, Metrics.Outcome.SLOW_SUCCESS);
        } else {
            windowMetrics.record(duration, durationUnit, Metrics.Outcome.SUCCESS);
        }

        numberOfSuccessfulCalls.incrementAndGet();
        totalNumberOfCalls.incrementAndGet();

        Snapshot windowMetricsSnapshot = windowMetrics.getSnapshot();

        calculateSlowCallRate(windowMetricsSnapshot);
        calculateFailureRate(windowMetricsSnapshot);
    }

    /**
     * Records a failed call.
     *
     * @param duration     - Call duration
     * @param durationUnit - Call duration units
     */
    public void onError(long duration, TimeUnit durationUnit) {
        if (durationUnit.toNanos(duration) > slowCallDurationThresholdInNanos) {
            numberOfSlowFailedCalls.incrementAndGet();
            windowMetrics.record(duration, durationUnit, Metrics.Outcome.SLOW_ERROR);
        } else {
            windowMetrics.record(duration, durationUnit, Metrics.Outcome.ERROR);
        }

        numberOfFailedCalls.incrementAndGet();
        totalNumberOfCalls.incrementAndGet();

        Snapshot windowMetricsSnapshot = windowMetrics.getSnapshot();
        calculateSlowCallRate(windowMetricsSnapshot);
        calculateFailureRate(windowMetricsSnapshot);
    }

    /**
     * Records that a call was not permitted by the circuit breaker.
     */
    public void onCallNotPermitted() {
        numberOfNotPermittedCalls.incrementAndGet();
    }

    @Override
    public long getTotalNumberOfCalls() {
        return totalNumberOfCalls.get();
    }

    @Override
    public long getNumberOfSuccessfulCalls() {
        return numberOfSuccessfulCalls.get();
    }

    @Override
    public long getNumberOfSlowSuccessfulCalls() {
        return numberOfSlowSuccessfulCalls.get();
    }

    @Override
    public long getNumberOfFailedCalls() {
        return numberOfFailedCalls.get();
    }

    @Override
    public long getNumberOfSlowFailedCalls() {
        return numberOfSlowFailedCalls.get();
    }

    @Override
    public long getNumberOfNotPermittedCalls() {
        return numberOfNotPermittedCalls.get();
    }

    @Override
    public double getFailureRate() {
        return failureRate.get();
    }

    @Override
    public double getSlowCallRate() {
        return slowCallRate.get();
    }

    @Override
    public String toString() {
        var metricsMap = Map.of(
                "totalNumberCalls", totalNumberOfCalls.get(),
                "numberSuccessfulCalls", numberOfSuccessfulCalls.get(),
                "numberSlowSuccessfulCalls", numberOfSlowSuccessfulCalls.get(),
                "numberFailedCalls", numberOfFailedCalls.get(),
                "numberSlowFailedCalls", numberOfSlowFailedCalls.get(),
                "numberNotPermittedCalls", numberOfNotPermittedCalls.get(),
                "failureRate", failureRate.get(),
                "slowCallRate", slowCallRate.get());

        return Json.encode(metricsMap).orElse("{}");
    }

    private void calculateSlowCallRate(Snapshot snapshot) {
        slowCallRate.set(snapshot.getSlowCallRate());
    }

    private void calculateFailureRate(Snapshot snapshot) {
        failureRate.set(snapshot.getFailureRate());
    }

    private static AtomicLong createGauge(MetricRegistry metricRegistry,
                                          String displayName,
                                          String nameFormat) {
        return metricRegistry.gauge(String.format(nameFormat, displayName), new AtomicLong(), AtomicLong::doubleValue);
    }

    private static AtomicDouble createDoubleGauge(MetricRegistry metricRegistry,
                                                  String displayName,
                                                  String nameFormat) {
        return metricRegistry.gauge(String.format(nameFormat, displayName),
                new AtomicDouble(),
                AtomicDouble::doubleValue);
    }
}
