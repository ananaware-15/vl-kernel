package com.tracelink.dnp.sdk.context.observe.js;

import com.tracelink.dnp.api.context.observe.ObserveClient;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.observe.BusinessMetricClientBase;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "ObserveClient")
public class ObserveClientJs {

    private final BusinessMetricClientJs businessMetricClient;

    public ObserveClientJs(ObserveClient delegate, PolyglotInterop interop) {
        businessMetricClient =
                new BusinessMetricClientJs((BusinessMetricClientBase) delegate.businessMetric(), interop);
    }

    @JsFunction(description = "Returns the Business Metric client instance.",
            parameters = {},
            returnType = @JsReturnType(
                    type = BusinessMetricClientJs.class,
                    description = "The Business Metric client instance."))
    @HostAccess.Export
    public BusinessMetricClientJs businessMetric() {
        return businessMetricClient;
    }
}
