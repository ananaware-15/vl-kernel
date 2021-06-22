package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.micrometer.core.instrument.Counter;
import org.graalvm.polyglot.HostAccess;

public class CounterJs extends MeterJs {

    private final Counter delegate;

    CounterJs(Counter delegate, JsWrapper jsWrapper) {
        super(delegate, jsWrapper);
        this.delegate = delegate;
    }

    @HostAccess.Export
    public void increment() {
        delegate.increment();
    }

    @HostAccess.Export
    public void increment(double amount) {
        delegate.increment(amount);
    }

    @HostAccess.Export
    public double count() {
        return delegate.count();
    }
}
