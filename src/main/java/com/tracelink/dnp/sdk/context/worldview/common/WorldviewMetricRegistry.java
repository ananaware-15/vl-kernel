package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.api.exceptions.BadRequestException;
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

    /**
     * Gets the counter
     *
     * @param metricEnum metric enum for which counter is needed
     * @return an instance of {@link Counter}
     */
    public Try<Counter> getCounter(WorldviewMetricsEnum metricEnum) {
        return Try.of(() -> {
            if (metricEnum == null) {
                throw new BadRequestException("WorldviewMetricRegistry: metricEnum passed to getCounter() is null");
            }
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
            if (metricEnum == null) {
                throw new BadRequestException("WorldviewMetricRegistry: metricEnum passed to getTimer() is null");
            }
            if (!this.timers.containsKey(metricEnum)) {
                timers.put(metricEnum, DefaultMetricRegistry.instance(moduleContext)
                        .timer(cls, metricEnum + "_TIMER"));
            }
            return this.timers.get(metricEnum);
        });
    }

    /**
     * Gets the counter that track errors
     *
     * @param metricEnum metric enum for which error counter is needed
     * @return an instance of {@link Counter}
     */
    public Try<Counter> getErrorCounter(WorldviewMetricsEnum metricEnum) {
        WorldviewMetricsEnum errorEnum = metricEnum.getFailureEnum();
        return getCounter(errorEnum);
    }


    /**
     * Gets the timer that track errors
     *
     * @param metricEnum metric enum for which error timer is needed
     * @return an instance of {@link Counter}
     */
    public Try<Timer> getErrorTimer(WorldviewMetricsEnum metricEnum) {
        return getTimer(metricEnum.getFailureEnum());
    }

}
