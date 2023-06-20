package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.wv.client.exception.WvClientException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;

public class MPFMetricRegistry {
    private final Class<?> cls;
    private final DefaultMetricRegistry metricRegistry;

    public MPFMetricRegistry(Class<?> cls, ModuleContext moduleContext) {
        this.cls = cls;
        this.metricRegistry = DefaultMetricRegistry.instance(moduleContext);
    }

    public Counter getCounter(String metricEnum) {
        return metricRegistry.counter(cls, metricEnum);
    }

    public Counter getSuccessCounter(String metricEnum) {
        return metricRegistry.counter(cls, metricEnum);
    }

    public Counter getFailureCounter(String metricEnum) {
        return metricRegistry.counter(cls, metricEnum);
    }

    /**
     * @param metricEnum metric enum for which failure counter is needed
     * @param ex         exception that caused the failure
     * @return an instance of {@link Counter}
     */
    public Counter getFailureCounter(String metricEnum, Throwable ex)  {
        return metricRegistry.counter(cls, metricEnum ,
                List.of(Pair.of("ERROR_CODE", ErrorHandlingUtils.getErrorCode(ex)),
                        Pair.of("ERROR_CLASS", ex.getClass().getSimpleName()))
        );
    }

    public Timer getTimer(String metricEnum) {
        return metricRegistry.timer(cls, metricEnum);
    }
}
