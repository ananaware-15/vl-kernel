package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;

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
        TOTAL_PUBLISH_FACT_MESSAGE_TIME,
        TOTAL_GENERATED_FACT_MESSAGE,
        TOTAL_SUCCESS_FACT_MESSAGE,
        TOTAL_FAILED_FACT_MESSAGE,
        TOTAL_GET_ONE,
        TOTAL_GET_ONE_TIME,
        TOTAL_FAILED_GET_ONE_WITHOUT_CACHE,
        TOTAL_FAILED_GET_ONE_WITH_CACHE,
        TOTAL_GET_ONE_WITHOUT_CACHE_TIME,

        TOTAL_GET_ONE_WITH_CACHE_TIME,
        TOTAL_STALE_CACHE_EMPTY_DB_QUERY_SCOPE,
        TOTAL_STALE_CACHE_DB_QUERY_SCOPE_TXID_ZERO,
        TOTAL_STALE_CACHE_CACHE_QUERY_SCOPE_TXID_ZERO,
        TOTAL_STALE_CACHE_QUERY_SCOPES_DIFF_GREATER_THAN_THRESHOLD,
        TOTAL_INSERT_ONE_REQUEST,
        TOTAL_INSERT_ONE_TIME,
        TOTAL_INSERT_MANY_REQUEST,
        TOTAL_INSERT_MANY_TIME
    }

    private final Class<?> cls;
    private final ModuleContext moduleContext;
    private final Map<TLDBMetricsEnum, Counter> counters;
    private final Map<TLDBMetricsEnum, Timer> timers;

    /**
     * Constructor
     *
     * @param cls           - Class needed for registering the metric
     * @param moduleContext - Module context
     */
    public TLDBMetricRegistry(Class<?> cls, ModuleContext moduleContext) {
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
    public Try<Counter> getCounter(TLDBMetricsEnum metricEnum) {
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
    public Try<Timer> getTimer(TLDBMetricsEnum metricEnum) {
        return Try.of(() -> {
            if (!this.timers.containsKey(metricEnum)) {
                timers.put(metricEnum, DefaultMetricRegistry.instance(moduleContext)
                        .timer(cls, metricEnum + "_TIMER"));
            }
            return this.timers.get(metricEnum);
        });
    }
}
