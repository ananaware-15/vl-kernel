package com.tracelink.dnp.sdk.context.metric.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import io.micrometer.core.instrument.Meter;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.List;
import java.util.stream.Collectors;

@JsClass(displayName = "Metric")
public abstract class MeterJs {

    private final Meter delegate;
    private final PolyglotInterop interop;

    MeterJs(Meter delegate, PolyglotInterop interop) {
        this.delegate = delegate;
        this.interop = interop;
    }

    /**
     * Get a set of measurements. Should always return the same number of measurements and in the same order,
     * regardless of the level of activity or the lack thereof.
     *
     * @return List of measurements
     */
    @JsFunction(description = "Get a set of measurements.",
            parameters = {},
            returnType = @JsReturnType(
                    type = MeasurementJs.class,
                    isArray = true,
                    description = "Set of measurements"))
    @HostAccess.Export
    public Value measure() {
        List<MeasurementJs> measurements = Lists.newArrayList(delegate.measure()).stream()
                .map(MeasurementJs::new)
                .collect(Collectors.toList());

        return interop.toGuestObject(measurements);
    }
}
