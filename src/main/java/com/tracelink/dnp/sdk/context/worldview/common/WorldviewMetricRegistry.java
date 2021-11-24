package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.exception.WvClientException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;

public class WorldviewMetricRegistry {

    private final Class<?> cls;
    private final DefaultMetricRegistry metricRegistry;

    /**
     * Constructor
     *
     * @param cls           - Class needed for registering the metric
     * @param moduleContext - Module context
     */
    public WorldviewMetricRegistry(Class<?> cls, ModuleContext moduleContext) {
        this.cls = cls;
        this.metricRegistry = DefaultMetricRegistry.instance(moduleContext);
    }

    /**
     * Gets the counter
     *
     * @param metricEnum metric enum for which counter is needed
     * @return an instance of {@link Counter}
     */
    public Try<Counter> getCounter(WorldviewMetricsEnum metricEnum) {
        return Try.of(() -> {
            if (metricEnum == null) {
                throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getCounter() is null");
            }
            return metricRegistry.counter(cls, metricEnum + "_COUNTER");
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
            if (metricEnum == null) {
                throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getTimer() is null");
            }
            return metricRegistry.timer(cls, metricEnum + "_TIMER");
        });
    }

}
