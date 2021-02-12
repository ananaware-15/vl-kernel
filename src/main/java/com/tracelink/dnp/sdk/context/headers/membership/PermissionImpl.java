package com.tracelink.dnp.sdk.context.headers.membership;

import com.tracelink.dnp.api.context.headers.membership.Permission;

public class PermissionImpl implements Permission {

    private String displayName;
    private String permissionName;
    private Boolean isAdministrationOnly;
    private String permissionType;

    public String displayName() {
        return displayName;
    }

    public void setDisplayName(String displayName) {
        this.displayName = displayName;
    }

    public PermissionImpl withDisplayName(String displayName) {
        this.displayName = displayName;
        return this;
    }

    public String permissionName() {
        return permissionName;
    }

    public void setPermissionName(String permissionName) {
        this.permissionName = permissionName;
    }

    public PermissionImpl withPermissionName(String permissionName) {
        this.permissionName = permissionName;
        return this;
    }

    public Boolean isAdministrationOnly() {
        return isAdministrationOnly;
    }

    public void setIsAdministrationOnly(Boolean isAdministrationOnly) {
        this.isAdministrationOnly = isAdministrationOnly;
    }

    public PermissionImpl withIsAdministrationOnly(Boolean isAdministrationOnly) {
        this.isAdministrationOnly = isAdministrationOnly;
        return this;
    }

    public String permissionType() {
        return permissionType;
    }

    public void setPermissionType(String permissionType) {
        this.permissionType = permissionType;
    }

    public PermissionImpl withPermissionType(String permissionType) {
        this.permissionType = permissionType;
        return this;
    }
}
