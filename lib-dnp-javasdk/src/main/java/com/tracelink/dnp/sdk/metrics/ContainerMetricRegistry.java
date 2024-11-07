package com.tracelink.dnp.sdk.metrics;

public class ContainerMetricRegistry {

    private static final MetricRegistry INSTANCE = new MetricRegistry();

    /**
     * Get the instance of the metric registry for metrics that cover the entire container, regardless of module.
     *
     * @return the singleton instance of the metric registry
     */
    public static MetricRegistry getInstance() {
        return INSTANCE;
    }
}
