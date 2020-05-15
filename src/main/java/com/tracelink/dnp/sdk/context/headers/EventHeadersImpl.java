package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import org.apache.commons.lang3.NotImplementedException;

public class EventHeadersImpl implements EventHeaders {

    private final HeadersInternalRequestHeaderV2 eventHeaders;
    private final TLAuthzTokenClient tokenClient;

    public EventHeadersImpl(TLAuthzTokenClient tokenClient, HeadersInternalRequestHeaderV2 eventHeaders) {
        this.tokenClient = tokenClient;
        this.eventHeaders = eventHeaders;
    }

    @Override
    public String eventTopic() {
        return eventHeaders.getEventName();
    }

    @Override
    public String licensePlate() {
        return eventHeaders.getLicensePlate();
    }

    @Override
    public String localizationCode() {
        return eventHeaders.getLocalizationCode();
    }

    @Override
    public String publisher() {
        return eventHeaders.getContext().getPublisher();
    }

    @Override
    public String ownerId() {
        return eventHeaders.getContext().getOwnerId();
    }

    /**
     * The Network Node Id.
     * @return The network node identifier.
     */
    @Override
    public String networkNodeId() {
        return this.tokenClient.getNetworkNodeId();
    }

    /**
     * The User Id.
     * @return The user identifier.
     */
    @Override
    public String userId() {
        throw new NotImplementedException("userId is not implemented");
    }

    /**
     * The User Email.
     * @return The user's email address.
     */
    @Override
    public String userEmail() {
        throw new NotImplementedException("userEmail is not implemented");
    }

    @Override
    public String appName() {
        return eventHeaders.getContext().getAppName();
    }

    @Override
    public String dataSpace() {
        return eventHeaders.getDataspace();
    }
}
