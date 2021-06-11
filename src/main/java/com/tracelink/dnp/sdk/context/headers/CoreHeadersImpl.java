package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.adminutils.EventHeaderUtils;
import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.headers.CoreHeaders;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.TLCollectionImpl;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.List;

public class CoreHeadersImpl implements CoreHeaders {

    protected final HeadersInternalRequestHeaderV2 eventHeaders;
    private final TLAuthzTokenClient tokenClient;
    private final CallStackUtils callStackUtils;
    private List<CallStackEntry> stack = null;

    /**
     * registers a way to change the ownerId of a EventHeaders object
     *
     * @param registerLogger the logger
     */
    public static void registerChangeOwnerFunctionForAdmin(ContextLogger registerLogger) {
        registerLogger.debug("Setup change owner id lambda");
        EventHeaderUtils.changeOwnerId = (EventHeaders eventHeaders, String ownerToBe) -> {
            CoreHeadersImpl impl = (CoreHeadersImpl) eventHeaders;
            impl.eventHeaders.getContext().withOwnerId(ownerToBe);
            // change contextualOwner as well since the prefixLookupManager gets key
            // by using contextualOwner instead of ownerId
            impl.eventHeaders.withContextualOwner(ownerToBe);
        };
    }

    CoreHeadersImpl(ModuleContext moduleContext,
                    HeadersInternalRequestHeaderV2 eventHeaders,
                    TLAuthzTokenClient tokenClient,
                    ContextLogger logger) {
        this.eventHeaders = eventHeaders;
        this.tokenClient = tokenClient;
        this.callStackUtils = new CallStackUtils(moduleContext, logger);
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
    public String userId() {
        return this.tokenClient.getUserId();
    }

    @Override
    @HostAccess.Export
    public String userEmail() {
        return this.tokenClient.getUserEmail();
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
        return StringUtils.defaultIfBlank(eventHeaders.getContextualOwner(), ownerId());
    }

    @Override
    @HostAccess.Export
    public TLCollection<CompanyMembership> companyMemberships() {
        List<CompanyMembership> memberships = tokenClient.getCompanyMemberships();
        return new TLCollectionImpl<>(memberships);
    }

    @Override
    @HostAccess.Export
    public TLCollection<ApplicationMembership> applicationMemberships() {
        List<ApplicationMembership> memberships = tokenClient.getApplicationMemberships();
        return new TLCollectionImpl<>(memberships);
    }

    @Override
    @HostAccess.Export
    public TLCollection<ProcessNetworkMembership> processNetworkMemberships() {
        List<ProcessNetworkMembership> memberships = tokenClient.getProcessNetworkMemberships();
        return new TLCollectionImpl<>(memberships);
    }

    @Override
    @HostAccess.Export
    public TLCollection<CallStackEntry> stack() {
        if (stack == null) {
            stack = callStackUtils.buildStack(eventHeaders);
        }
        return new TLCollectionImpl<>(stack);
    }
}
