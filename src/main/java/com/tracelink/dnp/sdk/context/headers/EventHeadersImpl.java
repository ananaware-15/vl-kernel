package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import org.graalvm.polyglot.HostAccess;

public class EventHeadersImpl implements EventHeaders {

    private final HeadersInternalRequestHeaderV2 eventHeaders;
    private final TLAuthzTokenClient tokenClient;

    public EventHeadersImpl(HeadersInternalRequestHeaderV2 eventHeaders, TLAuthzTokenClient tokenClient) {
        this.eventHeaders = eventHeaders;
        this.tokenClient = tokenClient;
    }

    @Override
    @HostAccess.Export
    public String eventTopic() {
        return eventHeaders.getEventName();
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
    public String publisher() {
        return eventHeaders.getContext().getPublisher();
    }

    @Override
    @HostAccess.Export
    public String ownerId() {
        return eventHeaders.getContext().getOwnerId();
    }

    /**
     * The Network Node Id.
     *
     * @return The network node identifier.
     */
    @Override
    @HostAccess.Export
    public String networkNodeId() {
        return this.tokenClient.getNetworkNodeId();
    }

    /**
     * The User Id.
     *
     * @return The user identifier.
     */
    @Override
    @HostAccess.Export
    public String userId() {
        return this.tokenClient.getUserId();
    }

    /**
     * The User Email.
     *
     * @return The user's email address.
     */
    @Override
    @HostAccess.Export
    public String userEmail() {
        return this.tokenClient.getUserEmail();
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
