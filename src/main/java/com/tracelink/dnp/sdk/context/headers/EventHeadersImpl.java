package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.graalvm.polyglot.HostAccess;

public class EventHeadersImpl extends CoreHeadersImpl implements EventHeaders {

    /**
     * Construct EventHeadersImpl.
     *
     * @param moduleContext - Module context
     * @param eventHeaders  - Event headers
     * @param tokenClient   - Authz token client
     * @param logger        - Context logger
     */
    public EventHeadersImpl(ModuleContext moduleContext,
                            HeadersInternalRequestHeaderV2 eventHeaders,
                            TLAuthzTokenClient tokenClient,
                            ContextLogger logger) {
        super(moduleContext, eventHeaders, tokenClient, logger);
    }

    @Override
    @HostAccess.Export
    public String eventTopic() {
        return eventHeaders.getEventName();
    }

    @Override
    @HostAccess.Export
    public String publisher() {
        return eventHeaders.getContext().getPublisher();
    }
}
