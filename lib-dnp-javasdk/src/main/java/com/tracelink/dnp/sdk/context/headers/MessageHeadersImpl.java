package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.Optional;

@JsClass(displayName = "MessageHeaders",
        extend = CoreHeadersImpl.class,
        description = "View the Message headers")
public class MessageHeadersImpl extends CoreHeadersImpl implements MessageHeaders {

    private final String messageType;
    private final String publishingAppName;

    /**
     * Construct MessageHeadersImpl.
     *
     * @param moduleContext - Module context
     * @param eventHeaders  - Event headers
     * @param tokenClient   - Authz token client
     * @param logger        - Context logger
     * @param mpfContext    - MPF context
     */
    public MessageHeadersImpl(ModuleContext moduleContext,
                              HeadersInternalRequestHeaderV2 eventHeaders,
                              TLAuthzTokenClient tokenClient,
                              ContextLogger logger,
                              MPFContext mpfContext) {
        super(moduleContext, eventHeaders, tokenClient, logger);
        this.messageType = Optional.ofNullable(mpfContext).map(MPFContext::inputMessageType).orElse(StringUtils.EMPTY);
        this.publishingAppName = Optional.ofNullable(mpfContext).map(MPFContext::publishingAppName)
                .orElse(StringUtils.EMPTY);
    }

    /**
     * Copy constructor.
     *
     * @param headers       - Headers to copy
     * @param requestHeader - Internal request headers
     */
    MessageHeadersImpl(MessageHeaders headers, HeadersInternalRequestHeaderV2 requestHeader) {
        super(headers, requestHeader);
        this.messageType = headers.messageType();
        this.publishingAppName = headers.publishingAppName();
    }

    /**
     * Construct MessageHeadersImpl.
     *
     * @param moduleContext - Module context
     * @param eventHeaders  - Event headers
     * @param tokenClient   - Authz token client
     * @param logger        - Context logger
     * @param message       - V2 MPF Message
     */
    public MessageHeadersImpl(ModuleContext moduleContext,
                              HeadersInternalRequestHeaderV2 eventHeaders,
                              TLAuthzTokenClient tokenClient,
                              ContextLogger logger,
                              Message message) {
        super(moduleContext, eventHeaders, tokenClient, logger);
        this.messageType = message.getMessageType();
        this.publishingAppName = eventHeaders.getContext().getAppName();
    }

    @JsFunction(description = "Input message type",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Input message type"))
    @Override
    @HostAccess.Export
    public String messageType() {
        return messageType;
    }

    @JsFunction(description = "Name of app that started the message handler chain",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Publishing application name"))
    @Override
    @HostAccess.Export
    public String publishingAppName() {
        return publishingAppName;
    }
}
