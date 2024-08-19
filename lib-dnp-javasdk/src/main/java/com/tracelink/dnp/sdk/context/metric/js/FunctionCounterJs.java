package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import io.micrometer.core.instrument.FunctionCounter;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "FunctionCounter",
        extend = MeterJs.class,
        description = "A counter that tracks a monotonically increasing function.")
public class FunctionCounterJs extends MeterJs {

    private final FunctionCounter delegate;

    FunctionCounterJs(FunctionCounter delegate, PolyglotInterop interop) {
        super(delegate, interop);
        this.delegate = delegate;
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
