package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class TLCircuitBreakerMetrics {

    private static final String METRIC_NAME_TOTAL_CALLS = "circuitBreaker.%s.totalNumberCalls";
    private static final String METRIC_NAME_NUM_SUCCESS = "circuitBreaker.%s.numberSuccessfulCalls";
    private static final String METRIC_NAME_NUM_SLOW_SUCCESS = "circuitBreaker.%s.numberSlowSuccessfulCalls";
    private static final String METRIC_NAME_NUM_FAILED = "circuitBreaker.%s.numberFailedCalls";
    private static final String METRIC_NAME_NUM_SLOW_FAILED = "circuitBreaker.%s.numberSlowFailedCalls";
    private static final String METRIC_NAME_NUM_NOT_PERMITTED = "circuitBreaker.%s.numberNotPermittedCalls";
    private static final String METRIC_NAME_FAILURE_RATE = "circuitBreaker.%s.failureRate";
    private static final String METRIC_NAME_SLOW_RATE = "circuitBreaker.%s.slowCallRate";

    private final long slowCallDurationThresholdInNanos;
    private final AtomicLong totalNumberOfCalls;
    private final AtomicLong numberOfSuccessfulCalls;
    private final AtomicLong numberOfSlowSuccessfulCalls;
    private final AtomicLong numberOfFailedCalls;
    private final AtomicLong numberOfSlowFailedCalls;

    /**
     * Construct TLCircuitBreakerMetrics.
     *
     * @param circuitBreaker - Circuit breaker
     * @param metricRegistry - Metric registry
     * @param displayName    - Circuit breaker display name
     */
    TLCircuitBreakerMetrics(CircuitBreaker circuitBreaker,
                            MetricRegistry metricRegistry,
                            String displayName) {

        this.slowCallDurationThresholdInNanos = circuitBreaker.getCircuitBreakerConfig()
                .getSlowCallDurationThreshold().toNanos();

        this.totalNumberOfCalls = createGauge(metricRegistry, displayName, METRIC_NAME_TOTAL_CALLS);
        this.numberOfSuccessfulCalls = createGauge(metricRegistry, displayName, METRIC_NAME_NUM_SUCCESS);
        this.numberOfSlowSuccessfulCalls = createGauge(metricRegistry, displayName, METRIC_NAME_NUM_SLOW_SUCCESS);
        this.numberOfFailedCalls = createGauge(metricRegistry, displayName, METRIC_NAME_NUM_FAILED);
        this.numberOfSlowFailedCalls = createGauge(metricRegistry, displayName, METRIC_NAME_NUM_SLOW_FAILED);

        metricRegistry.gauge(String.format(METRIC_NAME_FAILURE_RATE, displayName), circuitBreaker,
                cb -> cb.getMetrics().getFailureRate());
        metricRegistry.gauge(String.format(METRIC_NAME_SLOW_RATE, displayName), circuitBreaker,
                cb -> cb.getMetrics().getSlowCallRate());
        metricRegistry.gauge(String.format(METRIC_NAME_NUM_NOT_PERMITTED, displayName), circuitBreaker,
                cb -> cb.getMetrics().getNumberOfNotPermittedCalls());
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
        }
        numberOfSuccessfulCalls.incrementAndGet();
        totalNumberOfCalls.incrementAndGet();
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
        }
        numberOfFailedCalls.incrementAndGet();
        totalNumberOfCalls.incrementAndGet();
    }

    private static AtomicLong createGauge(MetricRegistry metricRegistry,
                                          String displayName,
                                          String nameFormat) {
        return metricRegistry.gauge(String.format(nameFormat, displayName), new AtomicLong(), AtomicLong::doubleValue);
    }
}
