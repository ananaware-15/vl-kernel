package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.Permission;

import java.util.ArrayList;
import java.util.List;

public class AccessRoleImpl implements AccessRole {

    private String id;
    private String name;
    private String networkNodeId;
    private List<Permission> permissions = new ArrayList<>();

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

    public List<Permission> permissions() {
        return permissions;
    }

    public void setPermissions(List<Permission> permissions) {
        this.permissions = permissions;
    }

    public AccessRoleImpl withPermissions(List<Permission> permissions) {
        this.permissions = permissions;
        return this;
    }
}
