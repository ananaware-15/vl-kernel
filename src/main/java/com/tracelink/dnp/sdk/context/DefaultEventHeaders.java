package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;

public class DefaultEventHeaders implements EventHeaders {

    HeadersInternalRequestHeaderV1 headerV1;

    public DefaultEventHeaders(HeadersInternalRequestHeaderV1 headerV1) {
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

    @Override
    public String appName() {
        return headerV1.getContext().getAppName();
    }

    @Override
    public String dataspace() {
        return headerV1.getDataspace();
    }
}
