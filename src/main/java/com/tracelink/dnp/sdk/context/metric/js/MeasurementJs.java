package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import io.micrometer.core.instrument.Measurement;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "Measurement")
public class MeasurementJs {

    private final Measurement delegate;

    MeasurementJs(Measurement delegate) {
        this.delegate = delegate;
    }

    @JsFunction(description = "Get the value for the measurement",
            parameters = {},
            returnType = @JsReturnType(type = Double.class, description = "Value for the measurement"))
    @HostAccess.Export
    public double getValue() {
        return delegate.getValue();
    }

    @JsFunction(description = "Get statistic type",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Statistic type name"))
    @HostAccess.Export
    public String getStatistic() {
        return delegate.getStatistic().name();
    }
}
