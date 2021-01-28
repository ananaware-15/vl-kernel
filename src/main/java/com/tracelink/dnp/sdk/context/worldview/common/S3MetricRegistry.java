package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.Map;

public class S3MetricRegistry {

    public enum S3MetricsEnum {
        DOES_OBJECT_EXISTS,
        GET_MODELED_OBJECT,
        GET_UNMODELED_OBJECT_AS_BYTES,
        GET_METADATA,
        GET_TAGS,
        PUT_MODELED_OBJECT,
        PUT_UNMODELED_OBJECT_AS_BYTES,
        UPDATE_MODELED_OBJECT,
        UPDATE_UNMODELED_OBJECT_AS_BYTES,
        DELETE_OBJECT,
        DELETE_OBJECTS,
        LIST_OBJECTS,
        LIST_NEXT_BATCH_OF_OBJECTS,
        GET_PRE_SIGNED_URL,
        GET_PRE_SIGNED_OBJECT_AS_BYTES,
        CREATE_MULTIPART_UPLOAD,
        UPLOAD_PART,
        COMPLETE_MULTIPART_UPLOAD,
        ABORT_MULTIPART_UPLOAD,
        GENERATE_PRESIGNED_URL,
        COPY_OBJECT,
        COPY_PRESIGNED_URL_OBJECT
    }

    private Class cls;
    private String appName;
    private Map<S3MetricsEnum, Counter> counters;
    private Map<S3MetricsEnum, Timer> timers;

    /**
     * Constructor
     *
     * @param cls     class needed for registering the metric
     * @param appName application name
     */
    public S3MetricRegistry(Class cls, String appName) {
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
    public Try<Counter> getCounter(S3MetricsEnum metricEnum) {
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
    public Try<Timer> getTimer(S3MetricsEnum metricEnum) {
        return Try.of(() -> {
            if (!this.timers.containsKey(metricEnum)) {
                timers.put(metricEnum, DefaultMetricRegistry.instance()
                        .timer(cls, metricEnum + "_TIMER", Pair.of("app", appName)));
            }
            return this.timers.get(metricEnum);
        });
    }

}
