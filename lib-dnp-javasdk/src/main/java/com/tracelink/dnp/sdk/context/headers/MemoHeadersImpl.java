package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.MemoHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "MemoHeaders",
        extend = CoreHeadersImpl.class,
        description = "View the Memo headers")
public class MemoHeadersImpl extends CoreHeadersImpl implements MemoHeaders {

    /**
     * Construct EventHeadersImpl.
     *
     * @param moduleContext - Module context
     * @param eventHeaders  - Event headers
     * @param tokenClient   - Authz token client
     * @param logger        - Context logger
     */
    public MemoHeadersImpl(ModuleContext moduleContext,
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
    MemoHeadersImpl(MemoHeaders headers, HeadersInternalRequestHeaderV2 requestHeader) {
        super(headers, requestHeader);
    }

    /**
     * Memo topic name
     *
     * @return Memo topic
     */
    @JsFunction(description = "Memo topic name",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Memo topic"))
    @HostAccess.Export
    @Override
    public String memoTopic() {
        return eventHeaders.getEventName();
    }
}
