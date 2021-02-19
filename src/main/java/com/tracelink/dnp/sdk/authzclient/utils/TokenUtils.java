package com.tracelink.dnp.sdk.authzclient.utils;

import com.tracelink.dnp.api.context.headers.membership.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.Permission;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.sdk.context.headers.membership.AccessRoleImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.CompanyMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.PermissionImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ProcessNetworkMembershipImpl;

import java.util.stream.Collectors;

/**
 * Utility class for operations related to parsing tokens.
 */
public class TokenUtils {

    /**
     * Map a CompanyMembership from the format AuthZ uses to build the token into the Opus API format.
     *
     * @param authzCompanyMembership - Company Membership in AuthZ flavor
     * @return Company Membership in API flavor
     */
    public static CompanyMembership mapAuthzToApiCompanyMembership(
            com.tracelink.dnp.pojos.authorizationmanager.tokenv2.CompanyMembership authzCompanyMembership) {
        return new CompanyMembershipImpl()
                .withId(authzCompanyMembership.getId())
                .withName(authzCompanyMembership.getName())
                .withNetworkNodeId(authzCompanyMembership.getNetworkNodeId())
                .withActive(authzCompanyMembership.getActive());
    }

    /**
     * Map an ApplicationMembership from the format AuthZ uses to build the token into the Opus API format.
     *
     * @param authzAppMembership - Application Membership in AuthZ flavor
     * @return Application Membership in API flavor
     */
    public static ApplicationMembership mapAuthzToApiAppMembership(
            com.tracelink.dnp.pojos.authorizationmanager.tokenv2.ApplicationMembership authzAppMembership) {
        return new ApplicationMembershipImpl()
                .withId(authzAppMembership.getId())
                .withServiceId(authzAppMembership.getServiceId())
                .withNetworkNodeId(authzAppMembership.getNetworkNodeId())
                .withApplicationName(authzAppMembership.getApplicationName())
                .withApplicationOwnerNetworkNodeId(authzAppMembership.getApplicationOwnerNetworkNodeId())
                .withActive(authzAppMembership.getActive())
                .withRoles(authzAppMembership.getRoles()
                        .stream().map(TokenUtils::mapAuthzToApiAccessRole).collect(Collectors.toList()));
    }

    /**
     * Map a ProcessNetworkMembership from the format AuthZ uses to build the token into the Opus API format.
     *
     * @param authzPnMembership - Process Network Membership in AuthZ flavor
     * @return Process Network Membership in API flavor
     */
    public static ProcessNetworkMembership mapAuthzToApiProcessNetworkMembership(
            com.tracelink.dnp.pojos.authorizationmanager.tokenv2.ProcessNetworkMembership authzPnMembership) {
        return new ProcessNetworkMembershipImpl()
                .withId(authzPnMembership.getId())
                .withProcessNetworkId(authzPnMembership.getProcessNetworkId())
                .withProcessNetworkName(authzPnMembership.getProcessNetworkName())
                .withNetworkNodeId(authzPnMembership.getNetworkNodeId())
                .withProcessNetworkOwnerNetworkNodeId(authzPnMembership.getProcessNetworkOwnerNetworkNodeId())
                .withActive(authzPnMembership.getActive())
                .withRoles(authzPnMembership.getRoles()
                        .stream().map(TokenUtils::mapAuthzToApiAccessRole).collect(Collectors.toList()));
    }

    private static AccessRole mapAuthzToApiAccessRole(
            com.tracelink.dnp.pojos.authorizationmanager.tokenv2.AccessRole authzAccessRole) {
        return new AccessRoleImpl()
                .withId(authzAccessRole.getId())
                .withName(authzAccessRole.getName())
                .withNetworkNodeId(authzAccessRole.getNetworkNodeId())
                .withPermissions(authzAccessRole.getPermissions()
                        .stream().map(TokenUtils::mapAuthzToApiPermission).collect(Collectors.toList()));
    }

    private static Permission mapAuthzToApiPermission(
            com.tracelink.dnp.pojos.authorizationmanager.tokenv2.Permission authzPermission) {
        return new PermissionImpl()
                .withDisplayName(authzPermission.getDisplayName())
                .withPermissionName(authzPermission.getPermissionName())
                .withIsAdministrationOnly(authzPermission.getIsAdministrationOnly())
                .withPermissionType(authzPermission.getPermissionType());
    }
}
