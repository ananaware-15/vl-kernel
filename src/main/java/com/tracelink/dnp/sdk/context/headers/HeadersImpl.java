package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.graalvm.polyglot.HostAccess;

public class HeadersImpl implements Headers {

    private final EventHeaders eventHeaders;
    private final MessageHeaders messageHeaders;

    /**
     * Construct HeadersImpl.
     *
     * @param moduleContext - Module context
     * @param eventHeaders  - Event headers
     * @param tokenClient   - Authz token client
     * @param mpfContext    - MPF context
     * @param logger        - Context logger
     */
    public HeadersImpl(ModuleContext moduleContext,
                       HeadersInternalRequestHeaderV2 eventHeaders,
                       TLAuthzTokenClient tokenClient,
                       MPFContext mpfContext,
                       ContextLogger logger) {
        this.eventHeaders = new EventHeadersImpl(moduleContext, eventHeaders, tokenClient, logger);
        this.messageHeaders = new MessageHeadersImpl(moduleContext, eventHeaders, tokenClient, logger, mpfContext);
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
