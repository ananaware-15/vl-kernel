package com.tracelink.dnp.sdk.metrics;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.TLBaseVerticle;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.ToDoubleFunction;
import java.util.stream.Collectors;

public class MetricRegistry {

    private final Map<String, String> defaultTags = Maps.newHashMap();
    private final MeterRegistry registry;
    private final String namePrefix;

    /**
     * Construct a metric registry for runtime-based metrics.
     */
    public MetricRegistry() {
        this.registry = BackendRegistries.getDefaultNow();
        this.namePrefix = "opus.runtime.";

        String sdkVersion = TLBaseVerticle.class.getPackage().getImplementationVersion();
        addDefaultTag("sdkVersion", sdkVersion);
    }

    /**
     * Construct a metric registry for module-based metrics.
     *
     * @param moduleContext - Module context
     */
    public MetricRegistry(ModuleContext moduleContext) {
        this.registry = BackendRegistries.getDefaultNow();
        this.namePrefix = String.format("%s.%s.", moduleContext.getAppName(), moduleContext.getModuleName());

        addDefaultTag("applicationId", moduleContext.getApplicationId());
        addDefaultTag("buildName", moduleContext.getBuildName());
        addDefaultTag("manifestId", moduleContext.getManifestId());
    }

    private void addDefaultTag(String tagName, String value) {
        defaultTags.put(tagName, StringUtils.defaultString(value));
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    @SafeVarargs
    public final Counter counter(String name, Pair<String, String>... tags) {
        return counter(name, toMap(tags));
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    public Counter counter(String name, List<Pair<String, String>> tags) {
        return counter(name, toMap(tags));
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    public Counter counter(String name, Map<String, String> tags) {
        String counterName = name(name);
        System.out.println("ZIK counterName=" + counterName);
        return registry.counter(counterName, tags(tags));
    }

    /**
     * Register a gauge that reports the value of the object after the function
     * {@code valueFunction} is applied. The registration will keep a weak reference to the object so it will
     * not prevent garbage collection. Applying {@code valueFunction} on the object should be thread safe.
     * <p>
     * If multiple gauges are registered with the same id, then the values will be aggregated and
     * the sum will be reported. For example, registering multiple gauges for active threads in
     * a thread pool with the same id would produce a value that is the overall number
     * of active threads. For other behaviors, manage it on the user side and avoid multiple
     * registrations.
     *
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param valueFunction - Function that produces an instantaneous gauge value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the gauge value is extracted
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    @SafeVarargs
    public final <T> T gauge(String name,
                             T obj,
                             ToDoubleFunction<T> valueFunction,
                             Pair<String, String>... tags) {
        return gauge(name, obj, valueFunction, toMap(tags));
    }

    /**
     * Register a gauge that reports the value of the object after the function
     * {@code valueFunction} is applied. The registration will keep a weak reference to the object so it will
     * not prevent garbage collection. Applying {@code valueFunction} on the object should be thread safe.
     * <p>
     * If multiple gauges are registered with the same id, then the values will be aggregated and
     * the sum will be reported. For example, registering multiple gauges for active threads in
     * a thread pool with the same id would produce a value that is the overall number
     * of active threads. For other behaviors, manage it on the user side and avoid multiple
     * registrations.
     *
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param valueFunction - Function that produces an instantaneous gauge value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the gauge value is extracted
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    public <T> T gauge(String name,
                       T obj,
                       ToDoubleFunction<T> valueFunction,
                       List<Pair<String, String>> tags) {
        return gauge(name, obj, valueFunction, toMap(tags));
    }

    /**
     * Register a gauge that reports the value of the object after the function
     * {@code valueFunction} is applied. The registration will keep a weak reference to the object so it will
     * not prevent garbage collection. Applying {@code valueFunction} on the object should be thread safe.
     * <p>
     * If multiple gauges are registered with the same id, then the values will be aggregated and
     * the sum will be reported. For example, registering multiple gauges for active threads in
     * a thread pool with the same id would produce a value that is the overall number
     * of active threads. For other behaviors, manage it on the user side and avoid multiple
     * registrations.
     *
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param valueFunction - Function that produces an instantaneous gauge value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the gauge value is extracted
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    public <T> T gauge(String name,
                       T obj,
                       ToDoubleFunction<T> valueFunction,
                       Map<String, String> tags) {
        return registry.gauge(name(name), tags(tags), obj, valueFunction);
    }

    /**
     * Measures the distribution of samples.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing distribution summary
     */
    @SafeVarargs
    public final DistributionSummary summary(String name, Pair<String, String>... tags) {
        return summary(name, toMap(tags));
    }

    /**
     * Measures the distribution of samples.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing distribution summary
     */
    public DistributionSummary summary(String name, List<Pair<String, String>> tags) {
        return summary(name, toMap(tags));
    }

    /**
     * Measures the distribution of samples.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing distribution summary
     */
    public DistributionSummary summary(String name, Map<String, String> tags) {
        return registry.summary(name(name), tags(tags));
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing timer
     */
    @SafeVarargs
    public final Timer timer(String name, Pair<String, String>... tags) {
        return timer(name, toMap(tags));
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing timer
     */
    public Timer timer(String name, List<Pair<String, String>> tags) {
        return timer(name, toMap(tags));
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing timer
     */
    public Timer timer(String name, Map<String, String> tags) {
        String timerName = name(name);
        System.out.println("ZIK timerName=" + timerName);
        return registry.timer(timerName, tags(tags));
    }

    private String name(String name) {
        return namePrefix + name;
    }

    @SafeVarargs
    private Map<String, String> toMap(Pair<String, String>... tags) {
        return toMap(Arrays.asList(tags));
    }

    private Map<String, String> toMap(List<Pair<String, String>> list) {
        return list.stream()
                .filter(pair -> ObjectUtils.allNotNull(pair.getLeft(), pair.getRight()))
                .distinct()
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));
    }

    private Tags tags(Map<String, String> tags) {
        // First add all the default tags
        Tags theTags = tags(defaultTags, Tags.empty());

        // Then add the user-supplied tags
        return tags(tags, theTags);
    }

    private Tags tags(Map<String, String> tags, Tags theTags) {
        for (Map.Entry<String, String> entry : tags.entrySet()) {
            if (StringUtils.isNotEmpty(entry.getKey())) {
                theTags = theTags.and(entry.getKey(), StringUtils.defaultString(entry.getValue()));
            }
        }

        return theTags;
    }
}
