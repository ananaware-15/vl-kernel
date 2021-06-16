package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.micrometer.core.instrument.FunctionCounter;
import org.graalvm.polyglot.HostAccess;

public class FunctionCounterJs extends MeterJs {

    private final FunctionCounter delegate;

    FunctionCounterJs(FunctionCounter delegate, JsWrapper jsWrapper) {
        super(delegate, jsWrapper);
        this.delegate = delegate;
    }

    @HostAccess.Export
    public double count() {
        return delegate.count();
    }
}
