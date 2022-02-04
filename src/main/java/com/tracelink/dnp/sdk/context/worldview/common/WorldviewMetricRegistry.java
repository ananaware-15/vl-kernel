package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.wv.client.exception.WvClientException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;

public class WorldviewMetricRegistry {

    private final Class<?> cls;
    private final DefaultMetricRegistry metricRegistry;

    private static final String COUNTER = "_COUNTER";
    private static final String SUCCESS_COUNTER = "_SUCCESS_COUNTER";
    private static final String FAILURE_COUNTER = "_FAIL_COUNTER";

    private static final String TIMER = "_TIMER";
    private static final String SUCCESS_TIMER = "_SUCCESS_TIMER";
    private static final String FAILURE_TIMER = "_FAIL_TIMER";

    private static final String ERROR_CODE = "ERROR_CODE";
    private static final String ERROR_CLASS = "ERROR_CLASS";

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
     * @throws WvClientException in case of metricEnum is null
     */
    public Counter getCounter(WorldviewMetricsEnum metricEnum) throws WvClientException {
        if (metricEnum == null) {
            throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getCounter() is null");
        }
        return metricRegistry.counter(cls, metricEnum + COUNTER);
    }

    /**
     * @param metricEnum metric enum for which success counter is needed
     * @return an instance of {@link Counter}
     * @throws WvClientException in case of metricEnum is null
     */
    public Counter getSuccessCounter(WorldviewMetricsEnum metricEnum) throws WvClientException {
        if (metricEnum == null) {
            throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getSuccessCounter() is null");
        }
        return metricRegistry.counter(cls, metricEnum + SUCCESS_COUNTER);
    }

    /**
     * @param metricEnum metric enum for which failure counter is needed
     * @return an instance of {@link Counter}
     * @throws WvClientException in case of metricEnum is null
     */
    public Counter getFailureCounter(WorldviewMetricsEnum metricEnum) throws WvClientException {
        if (metricEnum == null) {
            throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getFailureCounter() is null");
        }
        return metricRegistry.counter(cls, metricEnum + FAILURE_COUNTER);
    }

    /**
     * @param metricEnum metric enum for which failure counter is needed
     * @param ex         exception that caused the failure
     * @return an instance of {@link Counter}
     * @throws WvClientException in case of metricEnum is null
     */
    public Counter getFailureCounter(WorldviewMetricsEnum metricEnum, Throwable ex) throws WvClientException {
        if (metricEnum == null) {
            throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getFailureCounter() is null");
        }
        return metricRegistry.counter(cls, metricEnum + FAILURE_COUNTER,
                List.of(Pair.of(ERROR_CODE, getErrorCode(ex)),
                        Pair.of(ERROR_CLASS, ex.getClass().getSimpleName()))
        );
    }

    /**
     * Gets the timer
     *
     * @param metricEnum metric enum for which timer is needed
     * @return an instance of {@link Timer}
     * @throws WvClientException in case of metricEnum is null
     */
    public Timer getTimer(WorldviewMetricsEnum metricEnum) throws WvClientException {
        if (metricEnum == null) {
            throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getTimer() is null");
        }
        return metricRegistry.timer(cls, metricEnum + TIMER);
    }

    /**
     * @param metricEnum metric enum for which success timer is needed
     * @return an instance of {@link Counter}
     * @throws WvClientException in case of metricEnum is null
     */
    public Timer getSuccessTimer(WorldviewMetricsEnum metricEnum) throws WvClientException {
        if (metricEnum == null) {
            throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getSuccessTimer() is null");
        }
        return metricRegistry.timer(cls, metricEnum + SUCCESS_TIMER);
    }

    /**
     * @param metricEnum metric enum for which failure timer is needed
     * @return an instance of {@link Counter}
     * @throws WvClientException in case of metricEnum is null
     */
    public Timer getFailureTimer(WorldviewMetricsEnum metricEnum) throws WvClientException {
        if (metricEnum == null) {
            throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getFailureTimer() is null");
        }
        return metricRegistry.timer(cls, metricEnum + FAILURE_TIMER);
    }

    /**
     * @param metricEnum metric enum for which failure timer is needed
     * @param ex         exception that caused the failure
     * @return an instance of {@link Timer}
     * @throws WvClientException in case of metricEnum is null
     */
    public Timer getFailureTimer(WorldviewMetricsEnum metricEnum, Throwable ex) throws WvClientException {
        if (metricEnum == null) {
            throw new WvClientException("WorldviewMetricRegistry: metricEnum passed to getFailureTimer() is null");
        }
        return metricRegistry.timer(cls, metricEnum + FAILURE_TIMER,
                List.of(Pair.of(ERROR_CODE, getErrorCode(ex)),
                        Pair.of(ERROR_CLASS, ex.getClass().getSimpleName()))
        );
    }

    private String getErrorCode(Throwable ex) {
        if (NotFoundException.class.equals(ex.getClass())) {
            return "404";
        } else if (AccessDeniedException.class.equals(ex.getClass())) {
            return "403";
        } else if (WvClientException.class.equals(ex.getClass())
                || InternalServerErrorException.class.equals(ex.getClass())) {
            return "500";
        } else {
            return "400";
        }
    }

}
