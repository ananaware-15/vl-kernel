package com.tracelink.dnp.sdk.context.observe;

import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Completable;

import java.util.List;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;

public class BusinessMetricClientBase {

    private final ModuleContext moduleContext;
    private final HeadersInternalRequestHeaderV2 headers;
    private final TLAuthzTokenClient tokenClient;
    private final MessageClientRx messageClient;

    protected BusinessMetricClientBase(ModuleContext moduleContext,
                                       HeadersInternalRequestHeaderV2 headers,
                                       TLAuthzTokenClient tokenClient,
                                       MessageClientRx messageClient) {
        this.moduleContext = moduleContext;
        this.headers = headers;
        this.tokenClient = tokenClient;
        this.messageClient = messageClient;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public HeadersInternalRequestHeaderV2 getHeaders() {
        return headers;
    }

    public TLAuthzTokenClient getTokenClient() {
        return tokenClient;
    }

    public MessageClientRx getMessageClient() {
        return messageClient;
    }

    protected Completable sendMetrics(List<TLJsonObject> metrics) {
        metrics.forEach(this::addDefaultTags);
        return Completable.complete();
    }

    private void addDefaultTags(TLJsonObject metric) {
        metric.put("applicationName", moduleContext.getApplicationName());
        metric.put("ownerId", headers.getContext().getOwnerId());
        metric.put("contextualOwner", headers.getContextualOwner());
        metric.put("agentId", tokenClient.getAgentId());
        metric.put("userId", tokenClient.getUserId());
        metric.put("timestamp", utcNow());
    }
}
