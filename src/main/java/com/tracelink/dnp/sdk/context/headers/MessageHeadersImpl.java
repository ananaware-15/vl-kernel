package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import org.graalvm.polyglot.HostAccess;

public class MessageHeadersImpl implements MessageHeaders {
    private final HeadersInternalRequestHeaderV2 eventHeaders;
    private final TLAuthzTokenClient tokenClient;

    public MessageHeadersImpl(HeadersInternalRequestHeaderV2 eventHeaders, TLAuthzTokenClient tokenClient) {
        this.eventHeaders = eventHeaders;
        this.tokenClient = tokenClient;
    }

    @Override
    @HostAccess.Export
    public String licensePlate() {
        return eventHeaders.getLicensePlate();
    }

    @Override
    @HostAccess.Export
    public String localizationCode() {
        return eventHeaders.getLocalizationCode();
    }

    @Override
    @HostAccess.Export
    public String ownerId() {
        return eventHeaders.getContext().getOwnerId();
    }

    @Override
    @HostAccess.Export
    public String networkNodeId() {
        return this.tokenClient.getNetworkNodeId();
    }

    @Override
    @HostAccess.Export
    public String appName() {
        return eventHeaders.getContext().getAppName();
    }

    @Override
    @HostAccess.Export
    public String dataSpace() {
        return eventHeaders.getDataspace();
    }

    @Override
    @HostAccess.Export
    public String processNetworkId() {
        return eventHeaders.getProcessNetworkId();
    }

    @Override
    @HostAccess.Export
    public String contextualOwner() {
        return eventHeaders.getContextualOwner();
    }
}
