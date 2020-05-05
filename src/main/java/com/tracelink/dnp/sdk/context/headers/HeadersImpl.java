package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;

public class HeadersImpl implements Headers {

    private final EventHeaders eventHeaders;

    public HeadersImpl(TLAuthzTokenClient tokenClient, HeadersInternalRequestHeaderV2 headerV2) {
        this.eventHeaders = new EventHeadersImpl(tokenClient, headerV2);
    }

    @Override
    public EventHeaders event() {
        return eventHeaders;
    }

    @Override
    public MessageHeaders message() {
        return null;
    }
}
