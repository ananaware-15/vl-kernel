package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.accessrole.AccessRole;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.headers.membership.accessrole.AccessRoleImpl;
import com.tracelink.dnp.sdk.models.TLCollectionImpl;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@JsClass(displayName = "ApplicationMembership")
public class ApplicationMembershipImpl implements ApplicationMembership {

    private String id;
    private String serviceId;
    private String networkNodeId;
    private String applicationName;
    private String applicationOwnerNetworkNodeId;
    private TLCollection<String> partnerNetworkNodeIds = new TLCollectionImpl<>(new ArrayList<>());
    private TLCollection<AccessRole> roles = new TLCollectionImpl<>(new ArrayList<>());

    /**
     * Map an ApplicationMembership from the format AuthZ uses to build the token into the Opus API format.
     *
     * @param authzAppMembership - Application Membership in AuthZ flavor
     * @param roles              the roles rection of the token
     * @return Application Membership in API flavor
     */
    public static ApplicationMembership from(
            com.tracelink.dnp.pojos.authorization.tokenv4.ApplicationMembership authzAppMembership,
            com.tracelink.dnp.pojos.authorization.tokenv4.Roles roles) {
        return new ApplicationMembershipImpl()
                .withId(authzAppMembership.getId())
                .withServiceId(authzAppMembership.getServiceId())
                .withNetworkNodeId(authzAppMembership.getNetworkNodeId())
                .withApplicationName(authzAppMembership.getApplicationName())
                .withApplicationOwnerNetworkNodeId(authzAppMembership.getApplicationOwnerNetworkNodeId())
                .withPartnerNetworkNodeIds(authzAppMembership.getPartnerNetworkNodeIds())
                .withRoles(authzAppMembership.getRoles()
                        .stream()
                        .map(roleId -> roles.get(roleId).withId(roleId))
                        .map(AccessRoleImpl::from)
                        .peek(accessRole -> ((AccessRoleImpl) accessRole)
                                .setNetworkNodeId(authzAppMembership.getNetworkNodeId()))
                        .collect(Collectors.toList()));
    }

    @Override
    @JsFunction(description = "Get the membership ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Membership ID"))
    @HostAccess.Export
    public String id() {
        return id;
    }

    public ApplicationMembershipImpl withId(String id) {
        this.id = id;
        return this;
    }

    @Override
    @JsFunction(description = "Get the service ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Service ID"))
    @HostAccess.Export
    public String serviceId() {
        return serviceId;
    }

    public ApplicationMembershipImpl withServiceId(String serviceId) {
        this.serviceId = serviceId;
        return this;
    }

    @Override
    @JsFunction(description = "Get the Network Node ID associated with the membership",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Network node ID"))
    @HostAccess.Export
    public String networkNodeId() {
        return networkNodeId;
    }

    public ApplicationMembershipImpl withNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
        return this;
    }

    @Override
    @JsFunction(description = "Get the application name",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Application name"))
    @HostAccess.Export
    public String applicationName() {
        return applicationName;
    }

    public ApplicationMembershipImpl withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    @Override
    @JsFunction(description = "Get the application owner network node ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Application owner network node ID"))
    @HostAccess.Export
    public String applicationOwnerNetworkNodeId() {
        return applicationOwnerNetworkNodeId;
    }

    @Override
    @JsFunction(description = "Get the Process Teams Partner Network Node IDs",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = String.class,
                    description = "The Partner Network Node IDs"))
    @HostAccess.Export
    public TLCollection<String> partnerNetworkNodeIds() {
        return partnerNetworkNodeIds;
    }

    public ApplicationMembershipImpl withPartnerNetworkNodeIds(List<String> partnerNetworkNodeIds) {
        this.partnerNetworkNodeIds = new TLCollectionImpl<>(partnerNetworkNodeIds);
        return this;
    }

    public ApplicationMembershipImpl withPartnerNetworkNodeIds(TLCollection<String> partnerNetworkNodeIds) {
        this.partnerNetworkNodeIds = partnerNetworkNodeIds;
        return this;
    }

    public ApplicationMembershipImpl withApplicationOwnerNetworkNodeId(String applicationOwnerNetworkNodeId) {
        this.applicationOwnerNetworkNodeId = applicationOwnerNetworkNodeId;
        return this;
    }

    @Override
    @JsFunction(description = "Get the membership roles",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = AccessRoleImpl.class,
                    description = "Membership roles"))
    @HostAccess.Export
    public TLCollection<AccessRole> roles() {
        return roles;
    }

    public ApplicationMembershipImpl withRoles(List<AccessRole> roles) {
        this.roles = new TLCollectionImpl<>(roles);
        return this;
    }

    public ApplicationMembershipImpl withRoles(TLCollection<AccessRole> roles) {
        this.roles = roles;
        return this;
    }
}
