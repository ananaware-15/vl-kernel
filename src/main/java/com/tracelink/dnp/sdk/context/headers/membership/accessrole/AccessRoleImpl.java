package com.tracelink.dnp.sdk.context.headers.membership.accessrole;

import com.tracelink.dnp.api.context.headers.membership.accessrole.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.accessrole.Permission;
import com.tracelink.dnp.api.module.TLCollection;
import com.tracelink.dnp.sdk.module.TLCollectionImpl;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class AccessRoleImpl implements AccessRole {

    private String id;
    private String name;
    private String networkNodeId;
    private TLCollection<Permission> permissions = new TLCollectionImpl<>(new ArrayList<>());

    /**
     * Map an AccessRole from the format AuthZ uses to build the token into the Opus API format.
     *
     * @param authzAccessRole - Access Role in AuthZ flavor
     * @return Access Role in API flavor
     */
    public static AccessRole from(com.tracelink.dnp.pojos.authorization.tokenv2.AccessRole authzAccessRole) {
        return new AccessRoleImpl()
                .withId(authzAccessRole.getId())
                .withName(authzAccessRole.getName())
                .withNetworkNodeId(authzAccessRole.getNetworkNodeId())
                .withPermissions(authzAccessRole.getPermissions()
                        .stream().map(PermissionImpl::from).collect(Collectors.toList()));
    }

    @Override
    @HostAccess.Export
    public String id() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public AccessRoleImpl withId(String id) {
        this.id = id;
        return this;
    }

    @Override
    @HostAccess.Export
    public String name() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public AccessRoleImpl withName(String name) {
        this.name = name;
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

    public AccessRoleImpl withNetworkNodeId(String networkNodeId) {
        this.networkNodeId = networkNodeId;
        return this;
    }

    @Override
    @HostAccess.Export
    public TLCollection<Permission> permissions() {
        return permissions;
    }

    public void setPermissions(List<Permission> permissions) {
        this.permissions = new TLCollectionImpl<>(permissions);
    }

    public AccessRoleImpl withPermissions(List<Permission> permissions) {
        this.permissions = new TLCollectionImpl<>(permissions);
        return this;
    }
}
