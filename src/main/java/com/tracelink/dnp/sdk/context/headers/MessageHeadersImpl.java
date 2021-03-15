package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.TLCollectionImpl;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

public class MessageHeadersImpl implements MessageHeaders {

    private final HeadersInternalRequestHeaderV2 eventHeaders;
    private final TLAuthzTokenClient tokenClient;
    private final MPFContext mpfContext;
    private final CallStackUtils callStackUtils;
    private List<CallStackEntry> stack = null;

    /**
     * Construct MessageHeadersImpl.
     *
     * @param moduleContext - Module context
     * @param eventHeaders  - Event headers
     * @param tokenClient   - Authz token client
     * @param mpfContext    - MPF context
     * @param logger        - Context logger
     */
    public MessageHeadersImpl(ModuleContext moduleContext,
                              HeadersInternalRequestHeaderV2 eventHeaders,
                              TLAuthzTokenClient tokenClient,
                              MPFContext mpfContext,
                              ContextLogger logger) {
        this.eventHeaders = eventHeaders;
        this.tokenClient = tokenClient;
        this.mpfContext = mpfContext;
        this.callStackUtils = new CallStackUtils(moduleContext, logger);
    }

    @Override
    @HostAccess.Export
    public String messageType() {
        return fromMPFContext(MPFContext::inputMessageType);
    }

    @Override
    @HostAccess.Export
    public String licensePlate() {
        return eventHeaders.getLicensePlate();
    }

    @Override
    @HostAccess.Export
    public String localizationCode() {
        return eventHeaders.getLocalizationCode();
    }

    @Override
    @HostAccess.Export
    public String ownerId() {
        return eventHeaders.getContext().getOwnerId();
    }

    @Override
    @HostAccess.Export
    public String networkNodeId() {
        return this.tokenClient.getNetworkNodeId();
    }

    @Override
    @HostAccess.Export
    public String appName() {
        return eventHeaders.getContext().getAppName();
    }

    @Override
    @HostAccess.Export
    public String dataSpace() {
        return eventHeaders.getDataspace();
    }

    @Override
    @HostAccess.Export
    public String processNetworkId() {
        return eventHeaders.getProcessNetworkId();
    }

    @Override
    @HostAccess.Export
    public String partnerNetworkNodeId() {
        return eventHeaders.getPartnerNetworkNodeId();
    }

    @Override
    @HostAccess.Export
    public String businessObjectTypeId() {
        return eventHeaders.getBusinessObjectTypeId();
    }

    @Override
    @HostAccess.Export
    public String contextualOwner() {
        return eventHeaders.getContextualOwner();
    }

    @Override
    @HostAccess.Export
    public TLCollection<CallStackEntry> stack() {
        if (stack == null) {
            stack = callStackUtils.buildStack(eventHeaders);
        }
        return new TLCollectionImpl<>(stack);
    }

    private String fromMPFContext(Function<MPFContext, String> func) {
        return Optional.ofNullable(mpfContext).map(func).orElse(StringUtils.EMPTY);
    }
}
