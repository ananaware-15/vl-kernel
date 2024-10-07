package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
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
        TOTAL_GET_ONE_LATEST_REQUEST,
        TOTAL_GET_BY_ID_LATEST_REQUEST,
        TOTAL_GET_ONE_AFTER_TRANSACTION_REQUEST,
        TOTAL_GET_MANY_AFTER_TRANSACTION_REQUEST,
        TOTAL_GET_MANY_LATEST_REQUEST,
        TOTAL_GET_BY_ID_AFTER_TRANSACTION_REQUEST,
        TOTAL_SCAN_REQUEST,
        TOTAL_SCAN_LATEST_REQUEST,
        TOTAL_SCAN_AFTER_TRANSACTION_REQUEST,
        TOTAL_QUERY_LATEST_REQUEST,
        TOTAL_QUERY_AFTER_TRANSACTION_REQUEST,

        TOTAL_GET_ONE_WITH_CACHE_TIME,
        TOTAL_STALE_CACHE_EMPTY_DB_QUERY_SCOPE,
        TOTAL_STALE_CACHE_DB_QUERY_SCOPE_TXID_ZERO,
        TOTAL_STALE_CACHE_CACHE_QUERY_SCOPE_TXID_ZERO,
        TOTAL_STALE_CACHE_QUERY_SCOPES_DIFF_GREATER_THAN_THRESHOLD,
        TOTAL_INSERT_ONE_REQUEST,
        TOTAL_INSERT_ONE_WITH_DB_REQUEST,
        TOTAL_INSERT_ONE_TIME,
        TOTAL_INSERT_MANY_REQUEST,
        TOTAL_INSERT_MANY_WITH_DB_REQUEST,
        TOTAL_SAVE_ONE_REQUEST,
        INSERT_ONE_INVALIDATE_SCOPES,
        INSERT_MANY_INVALIDATE_SCOPES,
        SAVE_MANY_INVALIDATE_SCOPES,
        SAVE_ONE_INVALIDATE_SCOPES,
        BATCH_WRITE_INVALIDATE_SCOPES,
        INSERT_ONE_CREATE_BATCH,
        INSERT_MANY_CREATE_BATCH,
        SAVE_MANY_SAVE_BATCH,
        SAVE_ONE_SAVE_BATCH,
        INSERT_ONE_WV_CLIENT_SAVE_MANY,
        INSERT_MANY_WV_CLIENT_SAVE_MANY,
        SAVE_MANY_WV_CLIENT_SAVE_MANY,
        SAVE_ONE_WV_CLIENT_SAVE_MANY,
        BATCH_WRITE_WV_CLIENT_SAVE_MANY,
        TOTAL_SAVE_ONE_WITH_DB_REQUEST,
        TOTAL_SAVE_MANY_WITH_DB_REQUEST,
        TOTAL_SAVE_MANY_REQUEST,
        TOTAL_INSERT_MANY_TIME,
        TOTAL_BATCH_WRITE_REQUEST,
        TOTAL_BATCH_WRITE_WITH_DB_REQUEST,
        WV_CLIENT_ACQUIRE_CHANNEL,
        WV_CLIENT_RX_SEND,
        WV_CLIENT_DATA_WRAPPER_META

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
    public Counter getCounter(TLDBMetricsEnum metricEnum) {
        return DefaultMetricRegistry.instance(moduleContext)
                .counter(cls, metricEnum + "_COUNTER");
    }

    /**
     * Gets the timer
     *
     * @param metricEnum metric enum for which timer is needed
     * @return an instance of {@link Timer}
     */
    public Timer getTimer(TLDBMetricsEnum metricEnum) {
        return DefaultMetricRegistry.instance(moduleContext)
                        .timer(cls, metricEnum + "_TIMER");
    }
}
