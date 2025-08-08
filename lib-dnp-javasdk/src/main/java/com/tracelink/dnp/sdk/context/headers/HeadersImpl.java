package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MemoHeaders;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.InternalHeadersUtils;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "Headers",
        description = "Provides access to Event and Message headers")
public class HeadersImpl implements Headers {

    private final HeadersInternalRequestHeaderV2 requestHeader;
    private final EventHeaders eventHeaders;
    private final MessageHeaders messageHeaders;
    private final MemoHeaders memoHeaders;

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
        this.requestHeader = eventHeaders;
        this.eventHeaders = new EventHeadersImpl(moduleContext, eventHeaders, tokenClient, logger);
        this.messageHeaders = new MessageHeadersImpl(moduleContext, eventHeaders, tokenClient, logger, mpfContext);
        this.memoHeaders = new MemoHeadersImpl(moduleContext, eventHeaders, tokenClient, logger);
    }

    /**
     * Construct HeadersImpl.
     *
     * @param moduleContext - Module context
     * @param eventHeaders  - Event headers
     * @param tokenClient   - Authz token client
     * @param message       - V2 MPF Message
     * @param logger        - Context logger
     */
    public HeadersImpl(ModuleContext moduleContext,
                       HeadersInternalRequestHeaderV2 eventHeaders,
                       TLAuthzTokenClient tokenClient,
                       Message message,
                       ContextLogger logger) {
        this.requestHeader = eventHeaders;
        this.eventHeaders = new EventHeadersImpl(moduleContext, eventHeaders, tokenClient, logger);
        this.messageHeaders = new MessageHeadersImpl(moduleContext, eventHeaders, tokenClient, logger, message);
        this.memoHeaders = new MemoHeadersImpl(moduleContext, eventHeaders, tokenClient, logger);
    }

    /**
     * Copy constructor.
     *
     * @param headers - Headers to copy
     * @param logger  - Context logger
     */
    public HeadersImpl(Headers headers, ContextLogger logger) {
        this.requestHeader = InternalHeadersUtils.cloneHeaders(((HeadersImpl) headers).requestHeader)
                .withLicensePlate(logger.getLicensePlate());
        this.eventHeaders = new EventHeadersImpl(headers.event(), this.requestHeader);
        this.messageHeaders = new MessageHeadersImpl(headers.message(), this.requestHeader);
        this.memoHeaders = new MemoHeadersImpl(headers.memo(), this.requestHeader);
    }

    public HeadersInternalRequestHeaderV2 getRequestHeader() {
        return requestHeader;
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

    @JsFunction(description = "View the Memo headers",
            parameters = {},
            returnType = @JsReturnType(type = MemoHeadersImpl.class))
    @Override
    @HostAccess.Export
    public MemoHeaders memo() {
        return memoHeaders;
    }
}
