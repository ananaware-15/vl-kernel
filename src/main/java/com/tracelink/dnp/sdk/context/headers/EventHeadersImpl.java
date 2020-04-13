package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;

public class EventHeadersImpl implements EventHeaders {

    private final HeadersInternalRequestHeaderV2 eventHeaders;

    public EventHeadersImpl(HeadersInternalRequestHeaderV2 eventHeaders) {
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

    @Override
    public String appName() {
        return eventHeaders.getContext().getAppName();
    }

    @Override
    public String dataSpace() {
        return eventHeaders.getDataspace();
    }
}
