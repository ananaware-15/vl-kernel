package com.tracelink.dnp.sdk.context.headers.membership.accessrole;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonValue;
import com.tracelink.dnp.api.context.headers.membership.accessrole.Permission;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "Permission", description = "Permission information")
public class PermissionImpl implements Permission {

    private String displayName;
    private String permissionName;
    private Boolean isAdministrationOnly;
    private String permissionType;

    public enum PERMISSION_TYPE {
        APPLICATION_ACTION("APPLICATION_ACTION"),
        EXPERIENCE_TASK("EXPERIENCE_TASK"),
        CUSTOM("CUSTOM"),
        OBJECT_OPERATION("OBJECT_OPERATION"),
        MENU("MENU"),
        MENU_ITEM("MENU_ITEM");
        private final String value;
        @Override
        public String toString() {
            return this.value;
        }
        PERMISSION_TYPE(String value) {
            this.value = value;
        }
    }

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
    @JsFunction(description = "Get the display name",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Display name"))
    @JsonGetter("displayName")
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
    @JsFunction(description = "Get the permission name",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Permission name"))
    @JsonGetter("permissionName")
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
    @JsFunction(description = "Get whether the permission is admin only",
            parameters = {},
            returnType = @JsReturnType(type = Boolean.class, description = "Is admin only"))
    @JsonGetter("isAdministrationOnly")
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
    @JsFunction(description = "Get the permission type",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Permission"))
    @JsonGetter("permissionType")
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
