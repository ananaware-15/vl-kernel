package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.accessrole.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.sdk.context.headers.membership.accessrole.AccessRoleImpl;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class ProcessNetworkMembershipImpl implements ProcessNetworkMembership {

    private String id;
    private String processNetworkId;
    private String processNetworkName;
    private String networkNodeId;
    private String processNetworkOwnerNetworkNodeId;
    private List<AccessRole> roles = new ArrayList<>();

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

    @Override
    @HostAccess.Export
    public String id() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public ProcessNetworkMembershipImpl withId(String id) {
        this.id = id;
        return this;
    }

    @Override
    @HostAccess.Export
    public String processNetworkId() {
        return processNetworkId;
    }

    public void setProcessNetworkId(String processNetworkId) {
        this.processNetworkId = processNetworkId;
    }

    public ProcessNetworkMembershipImpl withProcessNetworkId(String processNetworkId) {
        this.processNetworkId = processNetworkId;
        return this;
    }

    @Override
    @HostAccess.Export
    public String processNetworkName() {
        return processNetworkName;
    }

    public void setProcessNetworkName(String processNetworkName) {
        this.processNetworkName = processNetworkName;
    }

    public ProcessNetworkMembershipImpl withProcessNetworkName(String processNetworkName) {
        this.processNetworkName = processNetworkName;
        return this;
    }

    @Override
    @HostAccess.Export
    public String networkNodeId() {
        return networkNodeId;
    }

    public void setNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
    }

    public ProcessNetworkMembershipImpl withNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
        return this;
    }

    @Override
    @HostAccess.Export
    public String processNetworkOwnerNetworkNodeId() {
        return processNetworkOwnerNetworkNodeId;
    }

    public void setProcessNetworkOwnerNetworkNodeId(String processNetworkOwnerNetworkNodeId) {
        this.processNetworkOwnerNetworkNodeId = processNetworkOwnerNetworkNodeId;
    }

    public ProcessNetworkMembershipImpl withProcessNetworkOwnerNetworkNodeId(String processNetworkOwnerNetworkNodeId) {
        this.processNetworkOwnerNetworkNodeId = processNetworkOwnerNetworkNodeId;
        return this;
    }

    @Override
    @HostAccess.Export
    public List<AccessRole> roles() {
        return roles;
    }

    public void setRoles(List<AccessRole> roles) {
        this.roles = roles;
    }

    public ProcessNetworkMembershipImpl withRoles(List<AccessRole> roles) {
        this.roles = roles;
        return this;
    }
}
