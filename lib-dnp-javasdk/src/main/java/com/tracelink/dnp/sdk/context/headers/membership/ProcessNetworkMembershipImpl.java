package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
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

@JsClass(displayName = "ProcessNetworkMembership")
public class ProcessNetworkMembershipImpl implements ProcessNetworkMembership {

    private String id;
    private String processNetworkId;
    private String processNetworkName;
    private String networkNodeId;
    private String processNetworkOwnerNetworkNodeId;
    private TLCollection<String> partnerNetworkNodeIds = new TLCollectionImpl<>(new ArrayList<>());
    private TLCollection<AccessRole> roles = new TLCollectionImpl<>(new ArrayList<>());

    /**
     * Map a ProcessNetworkMembership from the format AuthZ uses to build the token into the Opus API format.
     *
     * @param authzPnMembership - Process Network Membership in AuthZ flavor
     * @param roles             the roles rection of the token
     * @return Process Network Membership in API flavor
     */
    public static ProcessNetworkMembership from(
            com.tracelink.dnp.pojos.authorization.tokenv4.ProcessNetworkMembership authzPnMembership,
            com.tracelink.dnp.pojos.authorization.tokenv4.Roles roles) {
        return new ProcessNetworkMembershipImpl()
                .withId(authzPnMembership.getId())
                .withProcessNetworkId(authzPnMembership.getProcessNetworkId())
                .withProcessNetworkName(authzPnMembership.getProcessNetworkName())
                .withNetworkNodeId(authzPnMembership.getNetworkNodeId())
                .withProcessNetworkOwnerNetworkNodeId(authzPnMembership.getProcessNetworkOwnerNetworkNodeId())
                .withPartnerNetworkNodeIds(authzPnMembership.getPartnerNetworkNodeIds())
                .withRoles(authzPnMembership.getRoles()
                        .stream()
                        .map(roleId -> roles.get(roleId).withId(roleId))
                        .map(AccessRoleImpl::from)
                        .peek(accessRole -> ((AccessRoleImpl) accessRole)
                                .setNetworkNodeId(authzPnMembership.getNetworkNodeId()))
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

    public ProcessNetworkMembershipImpl withId(String id) {
        this.id = id;
        return this;
    }

    @Override
    @JsFunction(description = "Get the membership process network ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Process network ID"))
    @HostAccess.Export
    public String processNetworkId() {
        return processNetworkId;
    }

    public ProcessNetworkMembershipImpl withProcessNetworkId(String processNetworkId) {
        this.processNetworkId = processNetworkId;
        return this;
    }

    @Override
    @JsFunction(description = "Get the membership process network name",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Process network name"))
    @HostAccess.Export
    public String processNetworkName() {
        return processNetworkName;
    }

    public ProcessNetworkMembershipImpl withProcessNetworkName(String processNetworkName) {
        this.processNetworkName = processNetworkName;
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

    public ProcessNetworkMembershipImpl withNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
        return this;
    }

    @Override
    @JsFunction(description = "Get the process network owner network node ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Process network owner network node ID"))
    @HostAccess.Export
    public String processNetworkOwnerNetworkNodeId() {
        return processNetworkOwnerNetworkNodeId;
    }

    public ProcessNetworkMembershipImpl withProcessNetworkOwnerNetworkNodeId(String processNetworkOwnerNetworkNodeId) {
        this.processNetworkOwnerNetworkNodeId = processNetworkOwnerNetworkNodeId;
        return this;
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

    public ProcessNetworkMembershipImpl withPartnerNetworkNodeIds(List<String> partnerNetworkNodeIds) {
        this.partnerNetworkNodeIds = new TLCollectionImpl<>(partnerNetworkNodeIds);
        return this;
    }

    public ProcessNetworkMembershipImpl withPartnerNetworkNodeIds(TLCollection<String> partnerNetworkNodeIds) {
        this.partnerNetworkNodeIds = partnerNetworkNodeIds;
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

    public ProcessNetworkMembershipImpl withRoles(List<AccessRole> roles) {
        this.roles = new TLCollectionImpl<>(roles);
        return this;
    }

    public ProcessNetworkMembershipImpl withRoles(TLCollection<AccessRole> roles) {
        this.roles = roles;
        return this;
    }
}
