package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "EventHeaders",
        extend = CoreHeadersImpl.class,
        description = "View the Event headers")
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

    /**
     * Copy constructor.
     *
     * @param headers       - Headers to copy
     * @param requestHeader - Internal request headers
     */
    EventHeadersImpl(EventHeaders headers, HeadersInternalRequestHeaderV2 requestHeader) {
        super(headers, requestHeader);
    }

    @JsFunction(description = "Input event topic",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Input event topic"))
    @Override
    @HostAccess.Export
    public String eventTopic() {
        return eventHeaders.getEventName();
    }

    @JsFunction(description = "Return the publisher",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Publisher"))
    @Override
    @HostAccess.Export
    public String publisher() {
        return eventHeaders.getContext().getPublisher();
    }
}
