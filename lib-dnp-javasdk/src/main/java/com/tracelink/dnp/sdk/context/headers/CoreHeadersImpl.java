package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.api.context.headers.CoreHeaders;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.CompanyMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ProcessNetworkMembershipImpl;
import com.tracelink.dnp.sdk.models.TLCollectionImpl;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.List;

@JsClass(displayName = "CoreHeaders")
public class CoreHeadersImpl implements CoreHeaders {

    protected final HeadersInternalRequestHeaderV2 eventHeaders;
    private final TLAuthzTokenClient tokenClient;
    private final CallStackUtils callStackUtils;
    private List<CallStackEntry> stack = null;

    CoreHeadersImpl(ModuleContext moduleContext,
                    HeadersInternalRequestHeaderV2 eventHeaders,
                    TLAuthzTokenClient tokenClient,
                    ContextLogger logger) {
        this.eventHeaders = eventHeaders;
        this.tokenClient = tokenClient;
        this.callStackUtils = new CallStackUtils(moduleContext, logger);
    }

    CoreHeadersImpl(CoreHeaders headers, HeadersInternalRequestHeaderV2 requestHeader) {
        this.eventHeaders = requestHeader;
        this.tokenClient = ((CoreHeadersImpl) headers).tokenClient;
        this.callStackUtils = ((CoreHeadersImpl) headers).callStackUtils;
    }

    @JsFunction(description = "License plate",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "License plate"))
    @Override
    @HostAccess.Export
    public String licensePlate() {
        return eventHeaders.getLicensePlate();
    }

    @JsFunction(description = "Localization code",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Localization code"))
    @Override
    @HostAccess.Export
    public String localizationCode() {
        return eventHeaders.getLocalizationCode();
    }

    @JsFunction(description = "Language",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "User language"))
    @Override
    @HostAccess.Export
    public String language() {
        return tokenClient.getLanguage();
    }

    @JsFunction(description = "Locale",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "User locale"))
    @Override
    @HostAccess.Export
    public String locale() {
        return tokenClient.getLocale();
    }

    @JsFunction(description = "Time Zone",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "User time zone"))
    @Override
    @HostAccess.Export
    public String timeZone() {
        return tokenClient.getTimeZone();
    }

    @JsFunction(description = "The Owner ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Owner ID"))
    @Override
    @HostAccess.Export
    public String ownerId() {
        return eventHeaders.getContext().getOwnerId();
    }

    @JsFunction(description = "The User ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "User ID"))
    @Override
    @HostAccess.Export
    public String userId() {
        return this.tokenClient.getUserId();
    }

    @JsFunction(description = "The User's email",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "User email"))
    @Override
    @HostAccess.Export
    public String userEmail() {
        return this.tokenClient.getUserEmail();
    }

    @JsFunction(description = "The network node ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Network node ID"))
    @Override
    @HostAccess.Export
    public String networkNodeId() {
        return this.tokenClient.getNetworkNodeId();
    }

    @JsFunction(description = "The name of the current application",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Current application name"))
    @Override
    @HostAccess.Export
    public String appName() {
        return eventHeaders.getContext().getAppName();
    }

    @JsFunction(description = "The current data space",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Data space"))
    @Override
    @HostAccess.Export
    public String dataSpace() {
        return eventHeaders.getDataspace();
    }

    @JsFunction(description = "The process network ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Process network ID"))
    @Override
    @HostAccess.Export
    public String processNetworkId() {
        return eventHeaders.getProcessNetworkId();
    }

    @JsFunction(description = "The service ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Service ID"))
    @Override
    @HostAccess.Export
    public String serviceId() {
        return eventHeaders.getServiceId();
    }

    @JsFunction(description = "The Agent ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Agent ID"))
    @Override
    @HostAccess.Export
    public String agentId() {
        return tokenClient.getAgentId();
    }

    @JsFunction(description = "The OnBehalfOfUser Email",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "OnBehalfOfUser Email"))
    @Override
    @HostAccess.Export
    public String onBehalfOfUserEmail() {
        return tokenClient.getOnBehalfOfUserEmail();
    }

    @JsFunction(description = "The partner network node ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Partner network node ID"))
    @Override
    @HostAccess.Export
    public String partnerNetworkNodeId() {
        return eventHeaders.getPartnerNetworkNodeId();
    }

    @JsFunction(description = "The Business Object name for which the request is being processed",
            parameters = {},
            returnType = @JsReturnType(type = String.class,
                    description = "The Business Object name for which the request is being processed"))
    @Override
    @HostAccess.Export
    public String businessObject() {
        return eventHeaders.getBusinessObject();
    }

    @JsFunction(description = "The base objectType field set by the EG based on the UI request",
            parameters = {},
            returnType = @JsReturnType(type = String.class,
                    description = "The base objectType field set by the EG based on the UI request"))
    @Override
    @HostAccess.Export
    public String baseObjectType() {
        return eventHeaders.getBaseObjectType();
    }

    @JsFunction(description = "The agentId field set by the EG based on the UI request",
            parameters = {},
            returnType = @JsReturnType(type = String.class,
                    description = "The agentId field set by the EG based on the UI request"))
    @Override
    @HostAccess.Export
    public String agentId() {
        //return eventHeaders.getAgentId();
    }

    @JsFunction(description = "The type of operation done on the Business Object by the request",
            parameters = {},
            returnType = @JsReturnType(type = String.class,
                    description = "The type of operation done on the Business Object by the request"))
    @Override
    @HostAccess.Export
    public String operationType() {
        return eventHeaders.getOperationType();
    }

    @JsFunction(description = "The business object type ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Business object type ID"))
    @Override
    @HostAccess.Export
    public String businessObjectTypeId() {
        return eventHeaders.getBusinessObjectTypeId();
    }

    @JsFunction(description = "The contextual owner",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Contextual owner ID"))
    @Override
    @HostAccess.Export
    public String contextualOwner() {
        return StringUtils.defaultIfBlank(eventHeaders.getContextualOwner(), ownerId());
    }

    @JsFunction(description = "The Subscription Topic Name",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "GraphQL Subscription Topic Name"))
    @Override
    @HostAccess.Export
    public String subscriptionTopicName() {
        return eventHeaders.getSubscriptionTopicName();
    }

    @JsFunction(description = "The company memberships",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = CompanyMembershipImpl.class,
                    description = "The company memberships"))
    @Override
    @HostAccess.Export
    public TLCollection<CompanyMembership> companyMemberships() {
        List<CompanyMembership> memberships = tokenClient.getCompanyMemberships();
        return new TLCollectionImpl<>(memberships);
    }

    @JsFunction(description = "The application memberships",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = ApplicationMembershipImpl.class,
                    description = "The application memberships"))
    @Override
    @HostAccess.Export
    public TLCollection<ApplicationMembership> applicationMemberships() {
        List<ApplicationMembership> memberships = tokenClient.getApplicationMemberships();
        return new TLCollectionImpl<>(memberships);
    }

    @JsFunction(description = "The process network memberships",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = ProcessNetworkMembershipImpl.class,
                    description = "The ProcessNetworkMembershipImpl network memberships"))
    @Override
    @HostAccess.Export
    public TLCollection<ProcessNetworkMembership> processNetworkMemberships() {
        List<ProcessNetworkMembership> memberships = tokenClient.getProcessNetworkMemberships();
        return new TLCollectionImpl<>(memberships);
    }

    @JsFunction(description = "The call stack",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = CallStackEntryImpl.class,
                    description = "The call stack"))
    @Override
    @HostAccess.Export
    public TLCollection<CallStackEntry> stack() {
        if (stack == null) {
            stack = callStackUtils.buildStack(eventHeaders);
        }
        return new TLCollectionImpl<>(stack);
    }

    /**
     * Change the owner and contextual owner of this header to a different company ID
     *
     * @param ownerToBe the owner ID to switch to
     */
    public void changeOwnerId(String ownerToBe) {
        eventHeaders.getContext().withOwnerId(ownerToBe);
        // change contextualOwner as well since the prefixLookupManager gets key
        // by using contextualOwner instead of ownerId
        eventHeaders.withContextualOwner(ownerToBe);
    }

    /**
     * Change the contextual owner of this header to a different company ID
     *
     * @param contextualOwnerToBe the owner ID to switch to
     */
    public void changeContextualOwnerId(String contextualOwnerToBe) {
        eventHeaders.withContextualOwner(contextualOwnerToBe);
    }

    /**
     * Change the processNetwork to a new processNetwork
     *
     * @param processNetworkToBe the owner ID to switch to
     */
    public void changeProcessNetwork(String processNetworkToBe) {
        eventHeaders.withProcessNetworkId(processNetworkToBe);
    }

    /**
     * Change the owner and contextual owner of this header to a different company ID
     *
     * @param authZTokenToBe the owner ID to switch to
     */
    public void changeAuthZToken(String authZTokenToBe) {
        eventHeaders.getContext().withAuthzToken(authZTokenToBe);
    }

    /**
     * Get the authZ token from the context
     *
     * @return authZToken the current token
     */
    public String getAuthZToken() {
        return eventHeaders.getContext().getAuthzToken();
    }

}


