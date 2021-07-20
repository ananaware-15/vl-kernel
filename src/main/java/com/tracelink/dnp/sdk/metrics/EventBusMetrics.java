package com.tracelink.dnp.sdk.metrics;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

public class EventBusMetrics {

    private static final String EVNT_BUS_METRICS = "tracelink.eventbus";
    private static final String RETRY_COUNTERS = EVNT_BUS_METRICS + ".retries";
    private static final Map<Integer, EventBusMetrics> INSTANCES = Maps.newConcurrentMap();
    private final DefaultMetricRegistry metricClient;

    private EventBusMetrics(ModuleContext moduleContext) {
        metricClient = DefaultMetricRegistry.instance(moduleContext);
    }

    /**
     * Static getter function for singleton
     *
     * @param moduleContext - Module context
     * @return Singleton
     */
    public static EventBusMetrics getInstance(ModuleContext moduleContext) {
        return INSTANCES.computeIfAbsent(moduleContext.moduleHash(), hash -> new EventBusMetrics(moduleContext));
    }

    /**
     * Add a retry to the counter metric
     * @param app - Target app of send
     * @param retryNum - Number of retries
     */
    public void countRetry(String app, int retryNum) {
        String appName = StringUtils.removeEnd(app, ".");
        String metricName = String.join(".", RETRY_COUNTERS, appName, "retry" + retryNum);
        metricClient.counter(EventBusMetrics.class, metricName).increment();
    }
}
