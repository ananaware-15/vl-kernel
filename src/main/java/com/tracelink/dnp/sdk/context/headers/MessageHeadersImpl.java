package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.Optional;
import java.util.function.Function;

public class MessageHeadersImpl extends CoreHeadersImpl implements MessageHeaders {

    private final MPFContext mpfContext;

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
        this.mpfContext = mpfContext;
    }

    @Override
    @HostAccess.Export
    public String messageType() {
        return fromMPFContext(MPFContext::inputMessageType);
    }

    @Override
    @HostAccess.Export
    public String publishingAppName() {
        return fromMPFContext(MPFContext::publishingAppName);
    }

    private String fromMPFContext(Function<MPFContext, String> func) {
        return Optional.ofNullable(mpfContext).map(func).orElse(StringUtils.EMPTY);
    }
}
