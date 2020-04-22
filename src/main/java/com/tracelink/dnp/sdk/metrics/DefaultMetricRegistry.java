package com.tracelink.dnp.sdk.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Arrays;
import java.util.List;

public class DefaultMetricRegistry {

    private static final DefaultMetricRegistry INSTANCE = new DefaultMetricRegistry();
    private final MeterRegistry registry;

    private DefaultMetricRegistry() {
        this.registry = BackendRegistries.getDefaultNow();
    }

    public static DefaultMetricRegistry getInstance() {
        return INSTANCE;
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The base metric name
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    @SafeVarargs
    public final Counter counter(Class<?> owningClass, String name, Pair<String, String>... tags) {
        return counter(owningClass, name, Arrays.asList(tags));
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The base metric name
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    public Counter counter(Class<?> owningClass, String name, List<Pair<String, String>> tags) {
        return registry.counter(name(owningClass, name), tags(tags));
    }

    /**
     * Measures the distribution of samples.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The base metric name
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing distribution summary
     */
    @SafeVarargs
    public final DistributionSummary summary(Class<?> owningClass, String name, Pair<String, String>... tags) {
        return summary(owningClass, name, Arrays.asList(tags));
    }

    /**
     * Measures the distribution of samples.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The base metric name
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing distribution summary
     */
    public DistributionSummary summary(Class<?> owningClass, String name, List<Pair<String, String>> tags) {
        return registry.summary(name(owningClass, name), tags(tags));
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The base metric name
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing timer
     */
    @SafeVarargs
    public final Timer timer(Class<?> owningClass, String name, Pair<String, String>... tags) {
        return timer(owningClass, name, Arrays.asList(tags));
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The base metric name
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing timer
     */
    public Timer timer(Class<?> owningClass, String name, List<Pair<String, String>> tags) {
        return registry.timer(name(owningClass, name), tags(tags));
    }

    private static Tags tags(List<Pair<String, String>> tags) {
        Tags theTags = Tags.empty();
        for (Pair<String, String> tag : tags) {
            theTags.and(tag.getKey(), tag.getValue());
        }

        return theTags;
    }

    private static String name(Class<?> owningClass, String name) {
        return owningClass.getName() + "." + name;
    }
}
