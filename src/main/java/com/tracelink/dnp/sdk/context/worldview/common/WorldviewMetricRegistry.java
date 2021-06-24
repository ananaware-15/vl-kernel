package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;

import java.util.HashMap;
import java.util.Map;

public class WorldviewMetricRegistry {

    private final Class<?> cls;
    private final ModuleContext moduleContext;
    private final Map<WorldviewMetricsEnum, Counter> counters;
    private final Map<WorldviewMetricsEnum, Timer> timers;

    /**
     * Constructor
     *
     * @param cls           - Class needed for registering the metric
     * @param moduleContext - Module context
     */
    public WorldviewMetricRegistry(Class<?> cls, ModuleContext moduleContext) {
        this.cls = cls;
        this.moduleContext = moduleContext;
        this.counters = new HashMap<>();
        this.timers = new HashMap<>();
    }

    public Counter defaultCounter(Class<?> owningClass,
                                  String name,
                                  Pair<String, String>... tags) {
        return DefaultMetricRegistry.instance().counter(owningClass, name, tags);
    }

    public Timer defaultTimer(Class<?> owningClass,
                                  String name,
                                  Pair<String, String>... tags) {
        return DefaultMetricRegistry.instance().timer(owningClass, name, tags);
    }

    /**
     * Gets the counter
     *
     * @param metricEnum metric enum for which counter is needed
     * @return an instance of {@link Counter}
     */
    public Try<Counter> getCounter(WorldviewMetricsEnum metricEnum) {
        return Try.of(() -> {
            if (!this.counters.containsKey(metricEnum)) {
                counters.put(metricEnum, DefaultMetricRegistry.instance(moduleContext)
                        .counter(cls, metricEnum + "_COUNTER"));
            }
            return this.counters.get(metricEnum);
        });
    }

    /**
     * Gets the timer
     *
     * @param metricEnum metric enum for which timer is needed
     * @return an instance of {@link Timer}
     */
    public Try<Timer> getTimer(WorldviewMetricsEnum metricEnum) {
        return Try.of(() -> {
            if (!this.timers.containsKey(metricEnum)) {
                timers.put(metricEnum, DefaultMetricRegistry.instance(moduleContext)
                        .timer(cls, metricEnum + "_TIMER"));
            }
            return this.timers.get(metricEnum);
        });
    }

}
