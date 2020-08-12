package com.tracelink.dnp.sdk.metrics;

import com.google.common.collect.Maps;
import io.micrometer.core.instrument.Counter;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

public class EventBusMetrics {

    private static EventBusMetrics INSTANCE = null;
    private static final String EVNT_BUS_METRICS = "tracelink.eventbus";
    private static final String RETRY_COUNTERS = EVNT_BUS_METRICS + ".retries";
    private Map<String, Counter> sendCounters = Maps.newHashMap();

    private EventBusMetrics() {
    }

    /**
     * Static getter function for singleton
     * @return Singleton
     */
    public static EventBusMetrics getInstance() {
        if (null == INSTANCE) {
            INSTANCE = new EventBusMetrics();
        }
        return INSTANCE;
    }

    /**
     * Add a retry to the counter metric
     * @param app - Target app of send
     * @param retryNum - Number of retries
     */
    public void countRetry(String app, int retryNum) {
        String appName = StringUtils.removeEnd(app, ".");
        String metricName = String.format("%s.%s.retry%d", RETRY_COUNTERS, appName, retryNum);
        if (!sendCounters.containsKey(metricName)) {
            var counter = DefaultMetricRegistry.instance()
                    .counter(EventBusMetrics.class, RETRY_COUNTERS + "." + app + ".retry" + retryNum);
            counter.increment();
        } else {
            sendCounters.get(metricName).increment();
        }
    }
}
