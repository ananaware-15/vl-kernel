package com.tracelink.dnp.sdk.context.metric.js;

import io.micrometer.core.instrument.Measurement;
import org.graalvm.polyglot.HostAccess;

public class MeasurementJs {

    private final Measurement delegate;

    MeasurementJs(Measurement delegate) {
        this.delegate = delegate;
    }

    @HostAccess.Export
    public double getValue() {
        return delegate.getValue();
    }

    @HostAccess.Export
    public String getStatistic() {
        return delegate.getStatistic().name();
    }
}
