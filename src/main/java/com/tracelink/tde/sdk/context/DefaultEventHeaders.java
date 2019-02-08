package com.tracelink.tde.sdk.context;

import com.tracelink.tde.api.context.EventHeaders;
import com.tracelink.tde.sdk.models.RequestHeaderV1;

public class DefaultEventHeaders implements EventHeaders {

    RequestHeaderV1 headerV1;

    public DefaultEventHeaders(RequestHeaderV1 headerV1) {
        this.headerV1 = headerV1;
    }

    @Override
    public String eventTopic() {
        return headerV1.getEventName();
    }

    @Override
    public String licensePlate() {
        return headerV1.getLicensePlate();
    }

    @Override
    public String localizationCode() {
        return headerV1.getLocalizationCode();
    }

    @Override
    public String publisher() {
        return headerV1.getContext().getPublisher();
    }

    @Override
    public String ownerId() {
        return headerV1.getContext().getOwnerId();
    }
}
