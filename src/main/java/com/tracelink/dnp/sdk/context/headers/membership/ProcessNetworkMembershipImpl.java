package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.accessrole.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.headers.membership.accessrole.AccessRoleImpl;
import com.tracelink.dnp.sdk.utils.JsWrapper;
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
    private TLCollection<AccessRole> roles = new TLCollectionImpl<>(new ArrayList<>());

    /**
     * Map a ProcessNetworkMembership from the format AuthZ uses to build the token into the Opus API format.
     *
     * @param authzPnMembership - Process Network Membership in AuthZ flavor
     * @return Process Network Membership in API flavor
     */
    public static ProcessNetworkMembership from(
            com.tracelink.dnp.pojos.authorization.tokenv2.ProcessNetworkMembership authzPnMembership) {
        return new ProcessNetworkMembershipImpl()
                .withId(authzPnMembership.getId())
                .withProcessNetworkId(authzPnMembership.getProcessNetworkId())
                .withProcessNetworkName(authzPnMembership.getProcessNetworkName())
                .withNetworkNodeId(authzPnMembership.getNetworkNodeId())
                .withProcessNetworkOwnerNetworkNodeId(authzPnMembership.getProcessNetworkOwnerNetworkNodeId())
                .withRoles(authzPnMembership.getRoles()
                        .stream().map(AccessRoleImpl::from).collect(Collectors.toList()));
    }

    /**
     * Create a new ApplicationMembership from an existing but with a TLCollection that uses a JS wrapper.
     *
     * @param source    - Source membership
     * @param jsWrapper - JS wrapper
     * @return New ProcessNetworkMembership
     */
    public static ProcessNetworkMembership from(ProcessNetworkMembership source, JsWrapper jsWrapper) {
        TLCollectionImpl<AccessRole> roles = (TLCollectionImpl<AccessRole>) source.roles();
        return new ProcessNetworkMembershipImpl()
                .withId(source.id())
                .withProcessNetworkId(source.processNetworkId())
                .withProcessNetworkName(source.processNetworkName())
                .withNetworkNodeId(source.networkNodeId())
                .withProcessNetworkOwnerNetworkNodeId(source.processNetworkOwnerNetworkNodeId())
                .withRoles(new TLCollectionImpl<>(roles, jsWrapper));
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
