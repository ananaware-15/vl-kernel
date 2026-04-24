package com.tracelink.dnp.sdk.metrics;

import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;

public class MeterBuilder {

    private static final double[] PUBLISH_PERCENTILES = {0.90, 0.99};
    private static final Duration MAX_TIMER_VALUE = Duration.ofMinutes(5);
    private static final Duration EXPIRY = Duration.ofMinutes(10);
    private static final int BUFFER_LENGTH = 6;

    /**
     * Build a DistributionSummary meter.
     *
     * @param registry - Meter registry
     * @param name     - Meter name
     * @param tags     - Meter tags
     * @return DistributionSummary meter
     */
    public static DistributionSummary buildSummary(MeterRegistry registry, String name, Iterable<Tag> tags) {
        return DistributionSummary.builder(name)
                .tags(tags)
                .publishPercentiles(PUBLISH_PERCENTILES)
                .distributionStatisticExpiry(EXPIRY)
                .distributionStatisticBufferLength(BUFFER_LENGTH)
                .register(registry);
    }

    /**
     * Build a DistributionSummary meter with custom buckets and histogram quantiles
     *
     * @param registry          - Meter registry
     * @param name              - Meter name
     * @param maxValue          - Meter maximum expected value
     * @param publishHistogram  - Meter boolean whether to publish percentiles
     * @param tags              - Meter tags
     * @return DistributionSummary meter
     */
    public static DistributionSummary buildSummary(MeterRegistry registry, String name, Double maxValue,
                                                   boolean publishHistogram, Iterable<Tag> tags) {
        return DistributionSummary.builder(name)
                .tags(tags)
                .distributionStatisticExpiry(EXPIRY)
                .publishPercentileHistogram(publishHistogram)
                .minimumExpectedValue(0.1)
                .maximumExpectedValue(maxValue)
                .serviceLevelObjectives(10000.0, 50000.0, 100000.0, 1000000.0, 10000000.0, 100000000.0,
                        1000000000.0)
                .register(registry);
    }

    /**
     * Build a Timer meter.
     *
     * @param registry - Meter registry
     * @param name     - Meter name
     * @param tags     - Meter tags
     * @return Timer meter
     */
    public static Timer buildTimer(MeterRegistry registry, String name, Iterable<Tag> tags) {
        return Timer.builder(name)
                .tags(tags)
                .publishPercentiles(PUBLISH_PERCENTILES)
                .maximumExpectedValue(MAX_TIMER_VALUE)
                .distributionStatisticExpiry(EXPIRY)
                .distributionStatisticBufferLength(BUFFER_LENGTH)
                .register(registry);
    }

    /**
     * Build a Timer meter.
     *
     * @param registry - Meter registry
     * @param name     - Meter name
     * @param tags     - Meter tags
     * @param publishHistogram  - Meter boolean whether to publish percentiles
     * @return Timer meter
     */
    public static Timer buildTimer(MeterRegistry registry, String name, Iterable<Tag> tags,
                                   boolean publishHistogram) {
        return Timer.builder(name)
                .tags(tags)
                .publishPercentileHistogram(publishHistogram)
                .minimumExpectedValue(Duration.ofMillis(1))
                .distributionStatisticExpiry(EXPIRY)
                .distributionStatisticBufferLength(BUFFER_LENGTH)
                .register(registry);
    }
}
