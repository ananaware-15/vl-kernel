package com.tracelink.dnp.sdk.context.observe;

import com.tracelink.dnp.api.context.observe.BusinessMetricClient;
import com.tracelink.dnp.api.context.observe.ObserveClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "ObserveClient")
public class ObserveClientImpl implements ObserveClient {

    private final BusinessMetricClient businessMetricClient;

    /**
     * Construct ObserveClientImpl.
     *
     * @param headers       - Internal request headers
     * @param messageClient - Message client
     */
    public ObserveClientImpl(HeadersInternalRequestHeaderV2 headers, MessageClientRx messageClient) {
        this.businessMetricClient = new BusinessMetricClientImpl(headers, messageClient);
    }

    @JsFunction(description = "Returns the Business Metric client instance.",
            parameters = {},
            returnType = @JsReturnType(
                    type = BusinessMetricClientImpl.class,
                    description = "The Business Metric client instance."))
    @Override
    @HostAccess.Export
    public BusinessMetricClient businessMetric() {
        return businessMetricClient;
    }
}
