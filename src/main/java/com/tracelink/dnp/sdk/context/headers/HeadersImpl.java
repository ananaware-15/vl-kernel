package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import org.graalvm.polyglot.HostAccess;

public class HeadersImpl implements Headers {

    private final EventHeaders eventHeaders;
    private final MessageHeaders messageHeaders;

    public HeadersImpl(HeadersInternalRequestHeaderV2 headerV2, TLAuthzTokenClient tokenClient) {
        this.eventHeaders = new EventHeadersImpl(headerV2, tokenClient);
        this.messageHeaders = new MessageHeadersImpl(headerV2, tokenClient);
    }

    @Override
    @HostAccess.Export
    public EventHeaders event() {
        return eventHeaders;
    }

    @Override
    @HostAccess.Export
    public MessageHeaders message() {
        return messageHeaders;
    }
}
