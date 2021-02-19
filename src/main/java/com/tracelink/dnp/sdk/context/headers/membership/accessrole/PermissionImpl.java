package com.tracelink.dnp.sdk.context.headers.membership.accessrole;

import com.tracelink.dnp.api.context.headers.membership.accessrole.Permission;
import org.graalvm.polyglot.HostAccess;

public class PermissionImpl implements Permission {

    private String displayName;
    private String permissionName;
    private Boolean isAdministrationOnly;
    private String permissionType;

    /**
     * Map a Permission from the format AuthZ uses to build the token into the Opus API format.
     *
     * @param authzPermission - Permission in AuthZ flavor
     * @return Permission in API flavor
     */
    public static Permission from(com.tracelink.dnp.pojos.authorization.tokenv2.Permission authzPermission) {
        return new PermissionImpl()
                .withDisplayName(authzPermission.getDisplayName())
                .withPermissionName(authzPermission.getPermissionName())
                .withIsAdministrationOnly(authzPermission.getIsAdministrationOnly())
                .withPermissionType(authzPermission.getPermissionType());
    }

    @Override
    @HostAccess.Export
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

    @Override
    @HostAccess.Export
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

    @Override
    @HostAccess.Export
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

    @Override
    @HostAccess.Export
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
