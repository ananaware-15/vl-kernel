package com.tracelink.dnp.sdk.metrics;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.search.Search;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.ToDoubleFunction;

public class DefaultMetricRegistry implements MetricClient {

    private static final Map<Integer, DefaultMetricRegistry> INSTANCES = Maps.newConcurrentMap();
    private static final String MANIFEST_ID_TAG_NAME = "manifestId";
    private static final String APP_NAME_TAG_NAME = "applicationName";
    private static final String APP_ID_TAG_NAME = "applicationId";
    private static final String BUILD_NAME_TAG_NAME = "buildName";
    private static final String MODULE_NAME_TAG_NAME = "moduleName";

    private final List<Pair<String, String>> defaultTags = Lists.newArrayList();
    private final MeterRegistry registry;
    private final String manifestId;
    private final String moduleName;

    private DefaultMetricRegistry(ModuleContext moduleContext) {
        this.registry = BackendRegistries.getDefaultNow();
        this.manifestId = moduleContext.getManifestId();
        this.moduleName = moduleContext.getModuleName();

        addDefaultTag(MANIFEST_ID_TAG_NAME, manifestId);
        addDefaultTag(APP_NAME_TAG_NAME, moduleContext.getApplicationName());
        addDefaultTag(APP_ID_TAG_NAME, moduleContext.getApplicationId());
        addDefaultTag(BUILD_NAME_TAG_NAME, moduleContext.getBuildName());
        addDefaultTag(MODULE_NAME_TAG_NAME, moduleContext.getModuleName());
    }

    private void addDefaultTag(String tagName, String value) {
        defaultTags.add(Pair.of(tagName, StringUtils.defaultIfEmpty(value, "-")));
    }

    public static DefaultMetricRegistry instance(ModuleContext moduleContext) {
        return INSTANCES.computeIfAbsent(moduleContext.moduleHash(), hash -> new DefaultMetricRegistry(moduleContext));
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The name of the metric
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
     * @param name        - The name of the metric
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    public Counter counter(Class<?> owningClass, String name, List<Pair<String, String>> tags) {
        return registry.counter(name(owningClass, name), tags(tags));
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param owningClass - Class which owns the metric (class.getName())
     * @param name        - The name of the metric
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    @SafeVarargs
    public final Counter counter(String owningClass, String name, Pair<String, String>... tags) {
        return counter(owningClass, name, Arrays.asList(tags));
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param owningClass - Class which owns the metric (class.getName())
     * @param name        - The name of the metric
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    public Counter counter(String owningClass, String name, List<Pair<String, String>> tags) {
        return registry.counter(name(owningClass, name), tags(tags));
    }

    /**
     * Tracks a monotonically increasing value, automatically incrementing the counter whenever the value is observed.
     *
     * @param owningClass   - Class which owns the metric (class.getName())
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param countFunction - Function that produces a monotonically increasing counter value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the counter value is extracted
     * @return A new or existing function counter
     */
    @SafeVarargs
    public final <T> FunctionCounter counter(Class<?> owningClass,
                                             String name,
                                             T obj,
                                             ToDoubleFunction<T> countFunction,
                                             Pair<String, String>... tags) {
        return counter(owningClass, name, obj, countFunction, Arrays.asList(tags));
    }

    /**
     * Tracks a monotonically increasing value, automatically incrementing the counter whenever the value is observed.
     *
     * @param owningClass   - Class which owns the metric (class.getName())
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param countFunction - Function that produces a monotonically increasing counter value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the counter value is extracted
     * @return A new or existing function counter
     */
    public <T> FunctionCounter counter(Class<?> owningClass,
                                       String name,
                                       T obj,
                                       ToDoubleFunction<T> countFunction,
                                       List<Pair<String, String>> tags) {
        return registry.more().counter(name(owningClass, name), tags(tags), obj, countFunction);
    }

    /**
     * Tracks a monotonically increasing value, automatically incrementing the counter whenever the value is observed.
     *
     * @param owningClass   - Class which owns the metric (class.getName())
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param countFunction - Function that produces a monotonically increasing counter value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the counter value is extracted
     * @return A new or existing function counter
     */
    public <T> FunctionCounter counter(String owningClass,
                                       String name,
                                       T obj,
                                       ToDoubleFunction<T> countFunction,
                                       List<Pair<String, String>> tags) {
        return registry.more().counter(name(owningClass, name), tags(tags), obj, countFunction);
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
     * @param owningClass   - Class which owns the metric
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param valueFunction - Function that produces an instantaneous gauge value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the gauge value is extracted
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    @SafeVarargs
    public final <T> T gauge(Class<?> owningClass,
                             String name,
                             T obj,
                             ToDoubleFunction<T> valueFunction,
                             Pair<String, String>... tags) {
        return gauge(owningClass, name, obj, valueFunction, Arrays.asList(tags));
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
     * @param owningClass   - Class which owns the metric
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param valueFunction - Function that produces an instantaneous gauge value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the gauge value is extracted
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    public <T> T gauge(Class<?> owningClass,
                       String name,
                       T obj,
                       ToDoubleFunction<T> valueFunction,
                       List<Pair<String, String>> tags) {
        return registry.gauge(name(owningClass, name), tags(tags), obj, valueFunction);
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
     * @param owningClass   - Class which owns the metric
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param valueFunction - Function that produces an instantaneous gauge value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the gauge value is extracted
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    public <T> T gauge(String owningClass,
                       String name,
                       T obj,
                       ToDoubleFunction<T> valueFunction,
                       List<Pair<String, String>> tags) {
        return registry.gauge(name(owningClass, name), tags(tags), obj, valueFunction);
    }

    /**
     * Measures the distribution of samples.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The name of the metric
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
     * @param name        - The name of the metric
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing distribution summary
     */
    public DistributionSummary summary(Class<?> owningClass, String name, List<Pair<String, String>> tags) {
        return MeterBuilder.buildSummary(registry, name(owningClass, name), tags(tags));
    }

    /**
     * Measures the distribution of samples.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The name of the metric
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing distribution summary
     */
    public DistributionSummary summary(String owningClass, String name, List<Pair<String, String>> tags) {
        return MeterBuilder.buildSummary(registry, name(owningClass, name), tags(tags));
    }

    /**
     * Measures the distribution of samples.
     *
     * @param owningClass       - Class which owns the metric
     * @param name              - The name of the metric
     * @param maxValue          - Histogram maximum expected value
     * @param publishHistogram  - Boolean whether to publish percentiles
     * @param tags              - Sequence of dimensions for breaking down the name
     * @return A new or existing distribution summary
     */
    public DistributionSummary summary(String owningClass, String name, Double maxValue,
                                       boolean publishHistogram, List<Pair<String, String>> tags) {
        return MeterBuilder.buildSummary(registry, name(owningClass, name), maxValue,
                publishHistogram, tags(tags));
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param owningClass - Class which owns the metric
     * @param name        - The name of the metric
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
     * @param name        - The name of the metric
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing timer
     */
    public Timer timer(Class<?> owningClass, String name, List<Pair<String, String>> tags) {
        return MeterBuilder.buildTimer(registry, name(owningClass, name), tags(tags));
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param owningClass - Class which owns the metric (class.getName())
     * @param name        - The name of the metric
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing timer
     */
    @SafeVarargs
    public final Timer timer(String owningClass, String name, Pair<String, String>... tags) {
        return timer(owningClass, name, Arrays.asList(tags));
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param owningClass - Class which owns the metric (class.getName())
     * @param name        - The name of the metric
     * @param tags        - Sequence of dimensions for breaking down the name
     * @return A new or existing timer
     */
    public Timer timer(String owningClass, String name, List<Pair<String, String>> tags) {
        return MeterBuilder.buildTimer(registry, name(owningClass, name), tags(tags));
    }

    private Tags tags(List<Pair<String, String>> tags) {
        // First add all the default tags
        Tags theTags = tags(defaultTags, Tags.empty());

        // Then add the user-supplied tags
        return tags(tags, theTags);
    }

    private Tags tags(List<Pair<String, String>> tags, Tags theTags) {
        for (Pair<String, String> tag : tags) {
            theTags = theTags.and(tag.getKey(), tag.getValue());
        }

        return theTags;
    }

    private String name(Class<?> owningClass, String name) {
        return owningClass.getName() + "." + name;
    }

    private String name(String className, String name) {
        return className + "." + name;
    }

    /**
     * Remove all metrics from the registry.
     */
    public void removeAll() {
        Search search = Search.in(registry).tags(MANIFEST_ID_TAG_NAME, manifestId, MODULE_NAME_TAG_NAME, moduleName);
        search.meters().forEach(meter -> registry.remove(meter.getId()));
    }

    /**
     * Remove metric based on class, metric name, tags and metric type
     *
     * @param owningClass   class that owns the metric
     * @param name          name of the metric
     * @param tags          list of tags
     * @param type          metric type
     */
    public void removeByMeterId(Class<?> owningClass, String name, List<Pair<String, String>> tags, Meter.Type type) {
        registry.remove(new Meter.Id(name(owningClass, name), tags(tags), null, null, type));
    }
}
