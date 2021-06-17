package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.sdk.utils.JsWrapper;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

public class TimerJs extends MeterJs {

    private final Timer delegate;

    TimerJs(Timer delegate, JsWrapper jsWrapper) {
        super(delegate, jsWrapper);
        this.delegate = delegate;
    }

    @HostAccess.Export
    public void record(long amount) {
        delegate.record(amount, TimeUnit.MILLISECONDS);
    }

    @HostAccess.Export
    public Value record(Callable<Value> callback) {
        return Try.of(() -> delegate.recordCallable(callback))
                .orElse(Value.asValue(null));
    }

    @HostAccess.Export
    public long count() {
        return delegate.count();
    }

    @HostAccess.Export
    public double totalTime() {
        return delegate.totalTime(TimeUnit.MILLISECONDS);
    }

    @HostAccess.Export
    public double mean() {
        return delegate.mean(TimeUnit.MILLISECONDS);
    }

    @HostAccess.Export
    public double max() {
        return delegate.max(TimeUnit.MILLISECONDS);
    }

    static class SampleJs {

        private final Timer.Sample delegate;

        SampleJs(Timer.Sample delegate) {
            this.delegate = delegate;
        }

        @HostAccess.Export
        public long stop(TimerJs timer) {
            return delegate.stop(timer.delegate);
        }
    }
}
