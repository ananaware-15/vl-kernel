package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import io.micrometer.core.instrument.Counter;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "Counter",
        extend = MeterJs.class,
        description = "Monitors a monotonically increasing value.")
public class CounterJs extends MeterJs {

    private final Counter delegate;

    CounterJs(Counter delegate, PolyglotInterop interop) {
        super(delegate, interop);
        this.delegate = delegate;
    }

    @JsFunction(description = "Update the counter by one.",
            parameters = {},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void increment() {
        delegate.increment();
    }

    @JsFunction(description = "Update the counter by an amount.",
            parameters = {
                    @JsParameter(type = Double.class,
                            name = "amount",
                            description = "Amount to add to the counter")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void increment(double amount) {
        delegate.increment(amount);
    }

    @JsFunction(description = "The cumulative count since this counter was created.",
            parameters = {},
            returnType = @JsReturnType(type = Double.class,
                    description = "The cumulative count since this counter was created"))
    @HostAccess.Export
    public double count() {
        return delegate.count();
    }
}
