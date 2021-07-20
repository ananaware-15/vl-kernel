package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsAny;
import com.tracelink.dnp.sdk.models.js.JsGeneric;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

@JsClass(displayName = "Timer",
        extend = MeterJs.class,
        description = "Timer intended to track of a large number of short running events.")
public class TimerJs extends MeterJs {

    private final Timer delegate;

    TimerJs(Timer delegate, JsWrapper jsWrapper) {
        super(delegate, jsWrapper);
        this.delegate = delegate;
    }

    @JsFunction(description = "Updates the statistics kept by the timer with the specified amount of time.",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "amount",
                            description = "Duration of a single event being measured by this timer in milliseconds")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void record(long amount) {
        delegate.record(amount, TimeUnit.MILLISECONDS);
    }

    @JsFunction(description = "Executes the callback and records the time taken.",
            parameters = {
                    @JsParameter(type = TimerCallbackJs.class,
                            name = "callback",
                            description = "Function to execute and measure the execution time")
            },
            returnType = @JsReturnType(type = JsAny.class,
                    description = "The return value of the callback"))
    @HostAccess.Export
    public Value record(Callable<Value> callback) {
        return Try.of(() -> delegate.recordCallable(callback))
                .orElse(Value.asValue(null));
    }

    @JsFunction(description = "The number of times that stop has been called on this timer.",
            parameters = {},
            returnType = @JsReturnType(type = Long.class,
                    description = "The number of times that stop has been called on this timer"))
    @HostAccess.Export
    public long count() {
        return delegate.count();
    }

    @JsFunction(description = "The total time of recorded events.",
            parameters = {},
            returnType = @JsReturnType(type = Long.class,
                    description = "The total time of recorded events"))
    @HostAccess.Export
    public double totalTime() {
        return delegate.totalTime(TimeUnit.MILLISECONDS);
    }

    @JsFunction(description = "The distribution average for all recorded events.",
            parameters = {},
            returnType = @JsReturnType(type = Double.class,
                    description = "The distribution average for all recorded events"))
    @HostAccess.Export
    public double mean() {
        return delegate.mean(TimeUnit.MILLISECONDS);
    }

    @JsFunction(description = "The maximum time of a single event.",
            parameters = {},
            returnType = @JsReturnType(type = Double.class,
                    description = "The maximum time of a single event"))
    @HostAccess.Export
    public double max() {
        return delegate.max(TimeUnit.MILLISECONDS);
    }

    @JsClass(displayName = "Sample", description = "A timing sample.")
    static class SampleJs {

        private final Timer.Sample delegate;

        SampleJs(Timer.Sample delegate) {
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
            return delegate.stop(timer.delegate);
        }
    }

    @JsClass(displayName = "() => any")
    private static class TimerCallbackJs {
    }
}
