package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.micrometer.core.instrument.DistributionSummary;
import org.graalvm.polyglot.HostAccess;

public class DistributionSummaryJs extends MeterJs {

    private final DistributionSummary delegate;

    DistributionSummaryJs(DistributionSummary delegate, JsWrapper jsWrapper) {
        super(delegate, jsWrapper);
        this.delegate = delegate;
    }

    @HostAccess.Export
    public void record(double amount) {
        delegate.record(amount);
    }

    @HostAccess.Export
    public long count() {
        return delegate.count();
    }

    @HostAccess.Export
    public double totalAmount() {
        return delegate.totalAmount();
    }

    @HostAccess.Export
    public double mean() {
        return delegate.mean();
    }

    @HostAccess.Export
    public double max() {
        return delegate.max();
    }
}
