package com.tracelink.dnp.sdk.context.headers.membership.accessrole;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.headers.membership.accessrole.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.accessrole.Permission;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.pojos.authorization.rolev4.AuthorizationRoleV4;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.models.TLCollectionImpl;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@JsClass(displayName = "AccessRole", description = "Access role information")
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
    public static AccessRole from(com.tracelink.dnp.pojos.authorization.rolev4.AuthorizationRoleV4 authzAccessRole) {

        var appAction = authzAccessRole.getApplicationActions().stream()
                .map(name -> createPermission(name, "APPLICATION_ACTION"))
                .collect(Collectors.toList());

        var expTask = authzAccessRole.getExperienceTasks().stream()
                .map(name -> createPermission(name, "EXPERIENCE_TASK"))
                .collect(Collectors.toList());

        var custom = authzAccessRole.getCustom().stream()
                .map(name -> createPermission(name, "CUSTOM"))
                .collect(Collectors.toList());

        var objectOperations = authzAccessRole.getObjectOperations().stream()
                .map(name -> createPermission(name, "OBJECT_OPERATION"))
                .collect(Collectors.toList());

        var menu = authzAccessRole.getMenus().stream()
                .map(name -> createPermission(name, "MENU"))
                .collect(Collectors.toList());

        var menuItem = authzAccessRole.getMenuItems().stream()
                .map(name -> createPermission(name, "MENU_ITEM"))
                .collect(Collectors.toList());

        var allPermissions = Lists.newArrayList(appAction);
        allPermissions.addAll(expTask);
        allPermissions.addAll(custom);
        allPermissions.addAll(objectOperations);
        allPermissions.addAll(menu);
        allPermissions.addAll(menuItem);


        return new AccessRoleImpl()
                .withId(authzAccessRole.getId())
                .withName(authzAccessRole.getName())
                .withPermissions(allPermissions);
    }

    private static Permission createPermission(String name, String type) {
        return new PermissionImpl()
                .withPermissionName(name)
                .withDisplayName(name)
                .withPermissionType(type);
    }

    @Override
    @JsFunction(description = "Get the role ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Role ID"))
    @JsonGetter("id")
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
    @JsFunction(description = "Get the role name",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Role name"))
    @JsonGetter("name")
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
    @JsFunction(description = "Get the Network Node ID associated with the role",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Network Node ID"))
    @JsonGetter("networkNodeId")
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
    @JsFunction(description = "Get the role permissions",
            parameters = {},
            returnType = @JsReturnType(type = TLCollectionImpl.class,
                    genericType = PermissionImpl.class,
                    description = "Role permissions"))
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

    /**
     * convert RoleV4 To RoleV2 and return a token v2 accessRole object
     *
     * @param networkNodeId - Access Role in AuthZ flavor
     * @param roleId        - RoleId of v2 role
     * @param role4         - Rolev4 object
     * @return Access Role v2
     */
    public static
            com.tracelink.dnp.pojos.authorization.tokenv2.AccessRole getAccessRoleV2(String networkNodeId,
                                                                             String roleId, AuthorizationRoleV4 role4) {
        var actPerm = Lists.newArrayList(role4.getApplicationActions())
                .stream()
                .map(pName -> new com.tracelink.dnp.pojos.authorization.tokenv2.Permission().withPermissionName(pName)
                        .withPermissionType("APPLICATION_ACTION"))
                .collect(Collectors.toList());

        var expPerm = Lists.newArrayList(role4.getExperienceTasks())
                .stream()
                .map(pName -> new com.tracelink.dnp.pojos.authorization.tokenv2.Permission().withPermissionName(pName)
                        .withPermissionType("EXPERIENCE_TASK"))
                .collect(Collectors.toList());

        var customPerm = Lists.newArrayList(role4.getCustom())
                .stream()
                .map(pName -> new com.tracelink.dnp.pojos.authorization.tokenv2.Permission().withPermissionName(pName)
                        .withPermissionType("CUSTOM"))
                .collect(Collectors.toList());

        var objectOperation = Lists.newArrayList(role4.getCustom())
                .stream()
                .map(pName -> new com.tracelink.dnp.pojos.authorization.tokenv2.Permission().withPermissionName(pName)
                        .withPermissionType("OBJECT_OPERATION"))
                .collect(Collectors.toList());
        var menu = Lists.newArrayList(role4.getCustom())
                .stream()
                .map(pName -> new com.tracelink.dnp.pojos.authorization.tokenv2.Permission().withPermissionName(pName)
                        .withPermissionType("MENU"))
                .collect(Collectors.toList());
        var menuitem = Lists.newArrayList(role4.getCustom())
                .stream()
                .map(pName -> new com.tracelink.dnp.pojos.authorization.tokenv2.Permission().withPermissionName(pName)
                        .withPermissionType("MENU_ITEM"))
                .collect(Collectors.toList());

        var permissions = Lists.newArrayList(actPerm);
        permissions.addAll(expPerm);
        permissions.addAll(customPerm);
        permissions.addAll(objectOperation);
        permissions.addAll(menu);
        permissions.addAll(menuitem);

        return new com.tracelink.dnp.pojos.authorization.tokenv2.AccessRole()
                .withId(roleId)
                .withName(role4.getName())
                .withNetworkNodeId(networkNodeId)
                .withPermissions(permissions);
    }
}
