package com.tracelink.dnp.sdk.metrics;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.TLBaseVerticle;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.search.Search;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.Closeable;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.function.ToDoubleFunction;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_MODULE_NAME;

public class MetricRegistry implements Closeable {

    private static final String DEFAULT_SDK_VERSION = "unknown";
    private static final double[] PUBLISH_PERCENTILES = { 0.25, 0.50, 0.75, 0.90, 0.95, 0.99 };

    private final Map<String, String> defaultTags = Maps.newHashMap();
    private final MeterRegistry registry;
    private final String namePrefix;

    /**
     * Construct a metric registry for runtime-based metrics.
     */
    public MetricRegistry() {
        this(BackendRegistries.getDefaultNow());
    }

    /**
     * Construct a metric registry for runtime-based metrics.  Used by unit tests.
     *
     * @param meterRegistry - Meter registry
     */
    MetricRegistry(MeterRegistry meterRegistry) {
        this.registry = meterRegistry;
        this.namePrefix = String.join(".", DNP_RUNTIME_APP_NAME, DNP_RUNTIME_MODULE_NAME) + ".";

        addDefaultTag("sdkVersion", getSdkVersion());
    }

    /**
     * Construct a metric registry for module-based metrics.
     *
     * @param moduleContext - Module context
     */
    public MetricRegistry(ModuleContext moduleContext) {
        this(moduleContext, BackendRegistries.getDefaultNow());
    }

    /**
     * Construct a metric registry for module-based metrics.  Used by unit tests.
     *
     * @param moduleContext - Module context
     * @param meterRegistry - Meter registry
     */
    MetricRegistry(ModuleContext moduleContext, MeterRegistry meterRegistry) {
        this.registry = meterRegistry;
        this.namePrefix = String.format("%s.%s.", moduleContext.getAppName(), moduleContext.getModuleName());

        addDefaultTag("sdkVersion", getSdkVersion());
        addDefaultTag("applicationId", moduleContext.getApplicationId());
        addDefaultTag("applicationName", moduleContext.getAppName());
        addDefaultTag("buildName", moduleContext.getBuildName());
        addDefaultTag("manifestId", moduleContext.getManifestId());
        addDefaultTag("moduleName", moduleContext.getModuleName());
    }

    private void addDefaultTag(String tagName, String value) {
        defaultTags.put(tagName, StringUtils.defaultString(value));
    }

    /**
     * Close the MetricRegistry, removing all of the metrics that were registered.
     */
    @Override
    public void close() {
        removeAll("");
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
        return registry.counter(makeName(name), makeTags(tags));
    }

    /**
     * Tracks a monotonically increasing value, automatically incrementing the counter whenever the value is observed.
     *
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param countFunction - Function that produces an instantaneous gauge value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the gauge value is extracted
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    @SafeVarargs
    public final <T> T counter(String name,
                               T obj,
                               ToDoubleFunction<T> countFunction,
                               Pair<String, String>... tags) {
        return counter(name, obj, countFunction, toMap(tags));
    }

    /**
     * Tracks a monotonically increasing value, automatically incrementing the counter whenever the value is observed.
     *
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param countFunction - Function that produces an instantaneous gauge value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the gauge value is extracted
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    public <T> T counter(String name,
                         T obj,
                         ToDoubleFunction<T> countFunction,
                         List<Pair<String, String>> tags) {
        return counter(name, obj, countFunction, toMap(tags));
    }

    /**
     * Tracks a monotonically increasing value, automatically incrementing the counter whenever the value is observed.
     *
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param countFunction - Function that produces an instantaneous gauge value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @param <T>           - The type of the state object from which the gauge value is extracted
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    public <T> T counter(String name,
                         T obj,
                         ToDoubleFunction<T> countFunction,
                         Map<String, String> tags) {
        registry.more().counter(makeName(name), makeTags(tags), obj, countFunction);
        return obj;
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
        return registry.gauge(makeName(name), makeTags(tags), obj, valueFunction);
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
        return DistributionSummary.builder(makeName(name))
                .tags(makeTags(tags))
                .publishPercentiles(PUBLISH_PERCENTILES)
                .register(registry);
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
        return Timer.builder(makeName(name))
                .tags(makeTags(tags))
                .publishPercentiles(PUBLISH_PERCENTILES)
                .register(registry);
    }

    /**
     * Remove the metrics from the registry.
     *
     * @param namePrefix - Prefix of the metrics to remove
     */
    public void removeAll(String namePrefix) {
        String startsWith = makeName(namePrefix);
        Search search = Search.in(registry).name(name -> name.startsWith(startsWith));
        removeMeters(search.meters());
    }

    private void removeMeters(Collection<Meter> meters) {
        String manifestId = defaultTags.get("manifestId");
        meters.forEach(meter -> {
            Meter.Id meterId = meter.getId();
            boolean remove = StringUtils.isEmpty(manifestId)
                    || meterId.getTags().stream()
                    .anyMatch(tag -> tag.getKey().equals("manifestId") && tag.getValue().equals(manifestId));
            if (remove) {
                registry.remove(meterId);
            }
        });
    }

    private String makeName(String name) {
        return namePrefix + name;
    }

    @SafeVarargs
    private Map<String, String> toMap(Pair<String, String>... tags) {
        return toMap(Arrays.asList(tags));
    }

    private Map<String, String> toMap(List<Pair<String, String>> list) {
        return list.stream()
                .filter(Objects::nonNull)
                .filter(pair -> ObjectUtils.allNotNull(pair.getLeft(), pair.getRight()))
                .distinct()
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));
    }

    private Tags makeTags(Map<String, String> tags) {
        // First add all the default tags
        Tags theTags = makeTags(defaultTags, Tags.empty());

        // Then add the user-supplied tags
        return makeTags(tags, theTags);
    }

    private Tags makeTags(Map<String, String> tags, Tags theTags) {
        for (Map.Entry<String, String> entry : tags.entrySet()) {
            if (StringUtils.isNotEmpty(entry.getKey())) {
                theTags = theTags.and(entry.getKey(), StringUtils.defaultString(entry.getValue()));
            }
        }

        return theTags;
    }

    private static String getSdkVersion() {
        String sdkVersion = TLBaseVerticle.class.getPackage().getImplementationVersion();
        if (isNullOrEmpty(sdkVersion)) {
            // Try reading the manifest directly
            sdkVersion = Try.success(new Properties())
                    .mapTry(props -> {
                        props.load(TLBaseVerticle.class.getResourceAsStream("/META-INF/MANIFEST.MF"));
                        return props;
                    })
                    .map(props -> {
                        String version = props.getProperty("Implementation-Version");
                        if (isNullOrEmpty(version)) {
                            version = props.getProperty("Version");
                        }
                        return StringUtils.defaultIfEmpty(version, DEFAULT_SDK_VERSION);
                    })
                    .getOrElseGet(ex -> DEFAULT_SDK_VERSION);
        }
        return sdkVersion;
    }

    private static boolean isNullOrEmpty(String version) {
        return StringUtils.isEmpty(version) || "null".equals(version);
    }
}
