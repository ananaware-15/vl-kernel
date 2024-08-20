package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import io.micrometer.core.instrument.DistributionSummary;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "DistributionSummary",
        extend = MeterJs.class,
        description = "Track the sample distribution of events.")
public class DistributionSummaryJs extends MeterJs {

    private final DistributionSummary delegate;

    DistributionSummaryJs(DistributionSummary delegate, PolyglotInterop interop) {
        super(delegate, interop);
        this.delegate = delegate;
    }

    @JsFunction(description = "Updates the statistics kept by the summary with the specified amount.",
            parameters = {
                    @JsParameter(type = Double.class,
                            name = "amount",
                            description = "Amount for an event being measured")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void record(double amount) {
        delegate.record(amount);
    }

    @JsFunction(description = "The number of times that record has been called since this timer was created.",
            parameters = {},
            returnType = @JsReturnType(type = Double.class,
                    description = "The number of times that record has been called since this timer was created"))
    @HostAccess.Export
    public long count() {
        return delegate.count();
    }

    @JsFunction(description = "The total amount of all recorded events.",
            parameters = {},
            returnType = @JsReturnType(type = Double.class,
                    description = "The total amount of all recorded events"))
    @HostAccess.Export
    public double totalAmount() {
        return delegate.totalAmount();
    }

    @JsFunction(description = "The distribution average for all recorded events.",
            parameters = {},
            returnType = @JsReturnType(type = Double.class,
                    description = "The distribution average for all recorded events"))
    @HostAccess.Export
    public double mean() {
        return delegate.mean();
    }

    @JsFunction(description = "The maximum time of a single event.",
            parameters = {},
            returnType = @JsReturnType(type = Double.class,
                    description = "The maximum time of a single event"))
    @HostAccess.Export
    public double max() {
        return delegate.max();
    }
}
