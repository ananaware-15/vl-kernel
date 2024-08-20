package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import io.micrometer.core.instrument.Timer;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "TimerSample", description = "A timing sample.")
public class TimerSampleJs {

    private final Timer.Sample delegate;

    TimerSampleJs(Timer.Sample delegate) {
        this.delegate = delegate;
    }

    @JsFunction(description = "Records the duration of the operation.",
            parameters = {
                    @JsParameter(type = TimerJs.class,
                            name = "timer",
                            description = "The timer to record the sample to")
            },
            returnType = @JsReturnType(type = Long.class,
                    description = "The total duration of the sample in nanoseconds"))
    @HostAccess.Export
    public long stop(TimerJs timer) {
        return delegate.stop(timer.getDelegate());
    }
}
