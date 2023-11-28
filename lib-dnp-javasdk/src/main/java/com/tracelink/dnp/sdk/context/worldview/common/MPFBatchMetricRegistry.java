package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;

/**
 * This class is to register the metrics related to MPF Batch
 */
public class MPFBatchMetricRegistry {
    private final Class<?> cls;
    private final DefaultMetricRegistry metricRegistry;

    public MPFBatchMetricRegistry(Class<?> cls, ModuleContext moduleContext) {
        this.cls = cls;
        this.metricRegistry = DefaultMetricRegistry.instance(moduleContext);
    }

    /**
     * Gets the counter
     * @param metricEnum metricEnum
     * @return Counter
     */
    public Counter getCounter(String metricEnum) {
        return metricRegistry.counter(cls, metricEnum);
    }

    /**
     * Gets the counter
     * @param metricEnum metricEnum
     * @param tags       tags to add to the metric
     * @return Counter
     */
    public Counter getCounter(String metricEnum, List<Pair<String, String>> tags) {
        return metricRegistry.counter(cls, metricEnum, tags);
    }

    /**
     * Gets success counter
     * @param metricEnum metricEnum
     * @return Counter
     */
    public Counter getSuccessCounter(String metricEnum) {
        return metricRegistry.counter(cls, metricEnum);
    }

    /**
     * @param metricEnum metric enum for which failure counter is needed
     * @param ex         exception that caused the failure
     * @return an instance of {@link Counter}
     */
    public Counter getFailureCounter(String metricEnum, Throwable ex)  {
        return metricRegistry.counter(cls, metricEnum ,
                List.of(Pair.of("errorCode", ErrorHandlingUtils.getErrorCode(ex)),
                        Pair.of("errorClass", ex.getClass().getSimpleName()))
        );
    }

    /**
     * Gets the timer
     * @param metricEnum metricEnum
     * @return Timer
     */
    public Timer getTimer(String metricEnum) {
        return metricRegistry.timer(cls, metricEnum);
    }

    /**
     * @param metricEnum metric enum for which success timer is needed
     * @return an instance of {@link Counter}
     */
    public Timer getSuccessTimer(String metricEnum) {
        return metricRegistry.timer(cls, metricEnum + "_success_latency");
    }

    /**
     * @param metricEnum metric enum for which failure timer is needed
     * @param ex ex
     * @return an instance of {@link Counter}
     */
    public Timer getFailureTimer(String metricEnum, Throwable ex) {
        return metricRegistry.timer(cls, metricEnum + "_failure_latency",
                List.of(Pair.of("errorCode", ErrorHandlingUtils.getErrorCode(ex)),
                        Pair.of("errorClass", ex.getClass().getSimpleName()))
        );
    }
}
