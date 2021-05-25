package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.Map;

public class WorldviewMetricRegistry {

    private Class cls;
    private String appName;
    private Map<WorldviewMetricsEnum, Counter> counters;
    private Map<WorldviewMetricsEnum, Timer> timers;

    /**
     * Constructor
     *
     * @param cls     class needed for registering the metric
     * @param appName application name
     */
    public WorldviewMetricRegistry(Class cls, String appName) {
        this.cls = cls;
        this.appName = appName;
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
                counters.put(metricEnum, DefaultMetricRegistry.instance()
                        .counter(cls, metricEnum + "_COUNTER", Pair.of("app", appName)));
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
                timers.put(metricEnum, DefaultMetricRegistry.instance()
                        .timer(cls, metricEnum + "_TIMER", Pair.of("app", appName)));
            }
            return this.timers.get(metricEnum);
        });
    }

}
