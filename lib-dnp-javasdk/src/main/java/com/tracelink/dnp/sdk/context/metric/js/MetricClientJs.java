package com.tracelink.dnp.sdk.context.metric.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.List;
import java.util.Map;
import java.util.function.ToDoubleFunction;
import java.util.stream.Collectors;

@JsClass(displayName = "MetricClient", description = "Client interface to performance metrics")
public class MetricClientJs {

    private final DefaultMetricRegistry metricRegistry;
    private final PolyglotInterop interop;
    private final String moduleName;

    /**
     * Construct MetricClientJs.
     *
     * @param moduleContext - Module context
     * @param interop       - Polyglot interop
     */
    public MetricClientJs(ModuleContext moduleContext, PolyglotInterop interop) {
        this.metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        this.interop = interop;
        this.moduleName = String.join(".", moduleContext.getApplicationName(), moduleContext.getModuleName());
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param name - The name of the metric
     * @return A new or existing counter
     */
    @JsFunction(description = "Tracks a monotonically increasing value.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "name",
                            description = "Metric name")
            },
            returnType = @JsReturnType(type = CounterJs.class, description = "Counter metric"))
    @HostAccess.Export
    public CounterJs counter(String name) {
        return counter(name, null);
    }

    /**
     * Tracks a monotonically increasing value.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    @JsFunction(description = "Tracks a monotonically increasing value.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "name",
                            description = "Metric name"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Sequence of dimensions for breaking down the name")
            },
            returnType = @JsReturnType(type = CounterJs.class,
                    description = "A new or existing counter metric"))
    @HostAccess.Export
    public CounterJs counter(String name, TLJsonObject tags) {
        List<Pair<String, String>> tagsList = getTags(tags);
        Counter counter = metricRegistry.counter(moduleName, name, tagsList);
        return new CounterJs(counter, interop);
    }

    /**
     * Tracks a monotonically increasing value, automatically incrementing the counter whenever the value is observed.
     *
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param countFunction - Function that produces a monotonically increasing counter value from the state object
     * @return A new or existing counter
     */
    @JsFunction(description = "A counter that tracks a monotonically increasing function.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "name",
                            description = "Metric name"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "stateObject",
                            description = "State object used to compute a value"),
                    @JsParameter(type = ToDoubleFunctionJs.class,
                            name = "countFunction",
                            description = "Function that produces a monotonically increasing counter value from the "
                                    + "state object")
            },
            returnType = @JsReturnType(type = FunctionCounterJs.class,
                    description = "A new or existing function counter"))
    @HostAccess.Export
    public FunctionCounterJs counter(String name, Value obj, ToDoubleFunction<Value> countFunction) {
        return counter(name, obj, countFunction, null);
    }

    /**
     * Tracks a monotonically increasing value, automatically incrementing the counter whenever the value is observed.
     *
     * @param name          - The name of the metric
     * @param obj           - State object used to compute a value
     * @param countFunction - Function that produces a monotonically increasing counter value from the state object
     * @param tags          - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    @JsFunction(description = "A counter that tracks a monotonically increasing function.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "name",
                            description = "Metric name"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "stateObject",
                            description = "State object used to compute a value"),
                    @JsParameter(type = ToDoubleFunctionJs.class,
                            name = "countFunction",
                            description = "Function that produces a monotonically increasing counter value from the "
                                    + "state object"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Sequence of dimensions for breaking down the name")
            },
            returnType = @JsReturnType(type = FunctionCounterJs.class,
                    description = "A new or existing function counter"))
    @HostAccess.Export
    public FunctionCounterJs counter(String name, Value obj, ToDoubleFunction<Value> countFunction, TLJsonObject tags) {
        List<Pair<String, String>> tagsList = getTags(tags);
        FunctionCounter counter = metricRegistry.counter(moduleName, name, obj, countFunction, tagsList);
        return new FunctionCounterJs(counter, interop);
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
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    // @HostAccess.Export - Temporarily removing from exported interface
    public Value gauge(String name, Value obj, ToDoubleFunction<Value> valueFunction) {
        return gauge(name, obj, valueFunction, null);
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
     * @return The object that was passed in so the registration can be done as part of an assignment statement
     */
    // @HostAccess.Export - Temporarily removing from exported interface
    public Value gauge(String name, Value obj, ToDoubleFunction<Value> valueFunction, TLJsonObject tags) {
        List<Pair<String, String>> tagsList = getTags(tags);
        return metricRegistry.gauge(moduleName, name, obj, valueFunction, tagsList);
    }

    /**
     * Measures the distribution of samples.
     *
     * @param name - The name of the metric
     * @return A new or existing counter
     */
    @JsFunction(description = "Measures the distribution of samples.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "name",
                            description = "Metric name")
            },
            returnType = @JsReturnType(type = DistributionSummaryJs.class,
                    description = "A new or existing distribution summary counter"))
    @HostAccess.Export
    public DistributionSummaryJs summary(String name) {
        return summary(name, null);
    }

    /**
     * Measures the distribution of samples.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    @JsFunction(description = "Measures the distribution of samples.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "name",
                            description = "Metric name"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Sequence of dimensions for breaking down the name")
            },
            returnType = @JsReturnType(type = DistributionSummaryJs.class,
                    description = "A new or existing distribution summary counter"))
    @HostAccess.Export
    public DistributionSummaryJs summary(String name, TLJsonObject tags) {
        List<Pair<String, String>> tagsList = getTags(tags);
        DistributionSummary summary = metricRegistry.summary(moduleName, name, tagsList);
        return new DistributionSummaryJs(summary, interop);
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param name - The name of the metric
     * @return A new or existing counter
     */
    @JsFunction(description = "Measures the time taken for short tasks and the count of these tasks.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "name",
                            description = "Metric name")
            },
            returnType = @JsReturnType(type = TimerJs.class,
                    description = "A new or existing timer"))
    @HostAccess.Export
    public TimerJs timer(String name) {
        return timer(name, null);
    }

    /**
     * Measures the time taken for short tasks and the count of these tasks.
     *
     * @param name - The name of the metric
     * @param tags - Sequence of dimensions for breaking down the name
     * @return A new or existing counter
     */
    @JsFunction(description = "Measures the time taken for short tasks and the count of these tasks.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "name",
                            description = "Metric name"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "Sequence of dimensions for breaking down the name")
            },
            returnType = @JsReturnType(type = TimerJs.class,
                    description = "A new or existing timer"))
    @HostAccess.Export
    public TimerJs timer(String name, TLJsonObject tags) {
        List<Pair<String, String>> tagsList = getTags(tags);
        Timer timer = metricRegistry.timer(moduleName, name, tagsList);
        return new TimerJs(timer, interop);
    }

    /**
     * Start a timing sample using the {@link Clock#SYSTEM System clock}.
     *
     * @return A timing sample with start time recorded
     */
    @JsFunction(description = "Start a timing sample.",
            parameters = {},
            returnType = @JsReturnType(type = TimerSampleJs.class,
                    description = "A timing sample with start time recorded"))
    @HostAccess.Export
    public TimerSampleJs startTimer() {
        return new TimerSampleJs(Timer.start());
    }

    private List<Pair<String, String>> getTags(TLJsonObject tags) {
        return Try.ofNullable(tags)
                .map(jo -> jo.stream()
                        .filter(MetricClientJs::entryNoneNull)
                        .map(entry -> Pair.of(entry.getKey(), entry.getValue().toString()))
                        .filter(MetricClientJs::pairNoneEmpty)
                        .collect(Collectors.toList()))
                .orElse(Lists.newArrayList());
    }

    private static boolean entryNoneNull(Map.Entry<String, Object> entry) {
        return ObjectUtils.allNotNull(entry.getKey(), entry.getValue());
    }

    private static boolean pairNoneEmpty(Pair<String, String> pair) {
        return StringUtils.isNoneEmpty(pair.getLeft(), pair.getRight());
    }

    @JsClass(displayName = "(stateObject: object) => number")
    private static class ToDoubleFunctionJs {
    }
}
