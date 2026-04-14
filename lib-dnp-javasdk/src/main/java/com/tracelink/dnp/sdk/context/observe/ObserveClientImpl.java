package com.tracelink.dnp.sdk.context.observe;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.observe.BusinessMetricClient;
import com.tracelink.dnp.api.context.observe.ObserveClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.graalvm.polyglot.HostAccess;

public class ObserveClientImpl implements ObserveClient {

    private final BusinessMetricClient businessMetricClient;

    /**
     * Construct ObserveClientImpl.
     *
     * @param logger        - Context logger
     * @param moduleContext - Module context
     * @param headers       - Internal request headers
     * @param tokenClient   - Authz token client
     * @param messageClient - Message client
     */
    public ObserveClientImpl(ContextLogger logger,
                             ModuleContext moduleContext,
                             HeadersInternalRequestHeaderV2 headers,
                             TLAuthzTokenClient tokenClient,
                             MessageClientRx messageClient) {
        this.businessMetricClient =
                new BusinessMetricClientImpl(logger, moduleContext, headers, tokenClient, messageClient);
    }

    @Override
    public BusinessMetricClient businessMetric() {
        return businessMetricClient;
    }
}
