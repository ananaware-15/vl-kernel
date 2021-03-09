package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.TLCollectionImpl;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.List;

public class EventHeadersImpl implements EventHeaders {

    private final HeadersInternalRequestHeaderV2 eventHeaders;
    private final TLAuthzTokenClient tokenClient;
    private final CallStackUtils callStackUtils;
    private List<CallStackEntry> stack = null;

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
        this.eventHeaders = eventHeaders;
        this.tokenClient = tokenClient;
        this.callStackUtils = new CallStackUtils(moduleContext, logger);
    }

    @Override
    @HostAccess.Export
    public String eventTopic() {
        return eventHeaders.getEventName();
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
    public String publisher() {
        return eventHeaders.getContext().getPublisher();
    }

    @Override
    @HostAccess.Export
    public String ownerId() {
        return eventHeaders.getContext().getOwnerId();
    }

    /**
     * The Network Node Id.
     *
     * @return The network node identifier.
     */
    @Override
    @HostAccess.Export
    public String networkNodeId() {
        return this.tokenClient.getNetworkNodeId();
    }

    /**
     * The User Id.
     *
     * @return The user identifier.
     */
    @Override
    @HostAccess.Export
    public String userId() {
        return this.tokenClient.getUserId();
    }

    /**
     * The User Email.
     *
     * @return The user's email address.
     */
    @Override
    @HostAccess.Export
    public String userEmail() {
        return this.tokenClient.getUserEmail();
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

    /**
     * The Company Memberships.
     *
     * @return The company memberships.
     */
    @Override
    @HostAccess.Export
    public TLCollection<CompanyMembership> companyMemberships() {
        List<CompanyMembership> memberships = tokenClient.getCompanyMemberships();
        return new TLCollectionImpl<>(memberships);
    }

    /**
     * The Application Memberships.
     *
     * @return The application memberships.
     */
    @Override
    @HostAccess.Export
    public TLCollection<ApplicationMembership> applicationMemberships() {
        List<ApplicationMembership> memberships = tokenClient.getApplicationMemberships();
        return new TLCollectionImpl<>(memberships);
    }

    /**
     * The Process Network Memberships.
     *
     * @return The process network memberships.
     */
    @Override
    @HostAccess.Export
    public TLCollection<ProcessNetworkMembership> processNetworkMemberships() {
        List<ProcessNetworkMembership> memberships = tokenClient.getProcessNetworkMemberships();
        return new TLCollectionImpl<>(memberships);
    }

    /**
     * The Call Stack.
     *
     * @return The call stack.
     */
    @Override
    @HostAccess.Export
    public TLCollection<CallStackEntry> stack() {
        if (stack == null) {
            stack = callStackUtils.buildStack(eventHeaders);
        }
        return new TLCollectionImpl<>(stack);
    }
}
