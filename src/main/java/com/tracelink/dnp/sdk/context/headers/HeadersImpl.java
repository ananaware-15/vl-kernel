package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.EventUtils;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "Headers",
        description = "Provides access to Event and Message headers")
public class HeadersImpl implements Headers {

    private final EventHeaders eventHeaders;
    private final MessageHeaders messageHeaders;

    /**
     * Construct HeadersImpl.
     *
     * @param builder       - DNP Context Builder
     * @param tokenClient   - Authz token client
     */
    public HeadersImpl(DnpContextBuilder builder,
                       TLAuthzTokenClient tokenClient) {
        ModuleContext moduleContext = builder.getModuleContext();
        MPFContext mpfContext = builder.getMpfContext();
        ContextLogger logger = builder.getLogger();

        EventUtils eventUtils = new EventUtils(builder);
        HeadersInternalRequestHeaderV2 eventHeaders = eventUtils.createHeaderV2(builder.getHeader());

        this.eventHeaders = new EventHeadersImpl(moduleContext, eventHeaders, tokenClient, logger);
        this.messageHeaders = new MessageHeadersImpl(moduleContext, eventHeaders, tokenClient, logger, mpfContext);
    }

    @JsFunction(description = "View the Event headers",
            parameters = {},
            returnType = @JsReturnType(type = EventHeadersImpl.class))
    @Override
    @HostAccess.Export
    public EventHeaders event() {
        return eventHeaders;
    }

    @JsFunction(description = "View the Message headers",
            parameters = {},
            returnType = @JsReturnType(type = MessageHeadersImpl.class))
    @Override
    @HostAccess.Export
    public MessageHeaders message() {
        return messageHeaders;
    }
}
