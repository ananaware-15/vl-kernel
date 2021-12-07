package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;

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
    private final DefaultMetricRegistry metricRegistry;

    /**
     * Constructor
     *
     * @param cls           - Class needed for registering the metric
     * @param moduleContext - Module context
     */
    public TLDBCacheMetricRegistry(Class<?> cls, ModuleContext moduleContext) {
        this.cls = cls;
        this.metricRegistry = DefaultMetricRegistry.instance(moduleContext);
    }

    /**
     * Gets the counter
     *
     * @param metricEnum metric enum for which counter is needed
     * @return an instance of {@link Counter}
     */
    public Counter getCounter(TLDBCacheMetricsEnum metricEnum) {
        return metricRegistry.counter(cls, metricEnum + "_COUNTER");
    }

    /**
     * Gets the timer
     *
     * @param metricEnum metric enum for which timer is needed
     * @return an instance of {@link Timer}
     */
    public Timer getTimer(TLDBCacheMetricsEnum metricEnum) {
        return metricRegistry.timer(cls, metricEnum + "_TIMER");
    }
}
