package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;

public class DefaultEventHeaders implements EventHeaders {

    HeadersInternalRequestHeaderV2 headerV2;

    public DefaultEventHeaders(HeadersInternalRequestHeaderV2 headerV2) {
        this.headerV2 = headerV2;
    }

    @Override
    public String eventTopic() {
        return headerV2.getEventName();
    }

    @Override
    public String licensePlate() {
        return headerV2.getLicensePlate();
    }

    @Override
    public String localizationCode() {
        return headerV2.getLocalizationCode();
    }

    @Override
    public String publisher() {
        return headerV2.getContext().getPublisher();
    }

    @Override
    public String ownerId() {
        return headerV2.getContext().getOwnerId();
    }

    @Override
    public String appName() {
        return headerV2.getContext().getAppName();
    }

    @Override
    public String dataspace() {
        return headerV2.getDataspace();
    }
}
