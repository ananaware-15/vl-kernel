package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.Map;

public class TLDBMetricRegistry {

    public enum TLDBMetricsEnum {
        TOTAL_INSERT_REQUEST,
        TOTAL_PASSED_INSERT_REQUEST,
        TOTAL_FAILED_INSERT_REQUEST,
        TOTAL_UPDATE_REQUEST,
        TOTAL_PASSED_UPDATE_REQUEST,
        TOTAL_FAILED_UPDATE_REQUEST,
        TOTAL_DELETE_REQUEST,
        TOTAL_PASSED_DELETE_REQUEST,
        TOTAL_FAILED_DELETE_REQUEST,
        TOTAL_PREPARE_TO_GET_CUSTOMIZATION_TIME,
        TOTAL_GET_STORED_DATA_FROM_DB_TIME,
        TOTAL_GET_AND_PROCESS_CUSTOMIZATION_TIME,
        TOTAL_HANDLE_CUSTOMIZATION_THROUGH_PROCESSOR_CHAIN_TIME,
        TOTAL_PUBLISH_FACT_MESSAGE_TIME;
    }

    private Class cls;
    private String appName;
    private Map<TLDBMetricsEnum, Counter> counters;
    private Map<TLDBMetricsEnum, Timer> timers;

    /**
     * Constructor
     *
     * @param cls     class needed for registering the metric
     * @param appName application name
     */
    public TLDBMetricRegistry(Class cls, String appName) {
        this.cls = cls;
        this.appName = appName;
        this.counters = new HashMap<>();
        this.timers = new HashMap<>();
    }

    /**
     * Gets the counter
     *
     * @param metricEnum metric enum for which counter is needed
     * @return an instance of {@link Counter}
     */
    public Try<Counter> getCounter(TLDBMetricsEnum metricEnum) {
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
    public Try<Timer> getTimer(TLDBMetricsEnum metricEnum) {
        return Try.of(() -> {
            if (!this.timers.containsKey(metricEnum)) {
                timers.put(metricEnum, DefaultMetricRegistry.instance()
                        .timer(cls, metricEnum + "_TIMER", Pair.of("app", appName)));
            }
            return this.timers.get(metricEnum);
        });
    }
}
