package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;

import java.util.HashMap;
import java.util.Map;

public class TLDBCacheMetricRegistry {

    public enum TLDBCacheMetricsEnum {
        CACHE_GET_MISS,
        CACHE_GET_HIT,
        CACHE_GET_ERROR,
        CACHE_PUT,
        CACHE_PUT_ERROR,
        CACHE_DELETE_MISS,
        CACHE_DELETE_HIT,
        CACHE_DELETE_ERROR
    }

    private final Class<?> cls;
    private final ModuleContext moduleContext;
    private final Map<TLDBCacheMetricsEnum, Counter> counters;
    private final Map<TLDBCacheMetricsEnum, Timer> timers;

    /**
     * Constructor
     *
     * @param cls           - Class needed for registering the metric
     * @param moduleContext - Module context
     */
    public TLDBCacheMetricRegistry(Class<?> cls, ModuleContext moduleContext) {
        this.cls = cls;
        this.moduleContext = moduleContext;
        this.counters = new HashMap<>();
        this.timers = new HashMap<>();
    }

    /**
     * Gets the counter
     *
     * @param metricEnum metric enum for which counter is needed
     * @return an instance of {@link Counter}
     */
    public Try<Counter> getCounter(TLDBCacheMetricsEnum metricEnum) {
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
    public Try<Timer> getTimer(TLDBCacheMetricsEnum metricEnum) {
        return Try.of(() -> {
            if (!this.timers.containsKey(metricEnum)) {
                timers.put(metricEnum, DefaultMetricRegistry.instance(moduleContext)
                        .timer(cls, metricEnum + "_TIMER"));
            }
            return this.timers.get(metricEnum);
        });
    }

}
