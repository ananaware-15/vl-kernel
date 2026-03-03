package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ProcessNetworkMembershipImpl;

import java.util.List;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public final class WorldviewClientTestUtil {

    public static TLAuthzTokenClient mockOwnerMemberships(String appOwnerId,
                                                          String appName,
                                                          String processNetworkId,
                                                          List<String> processTeamMemberships) {
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        when(tokenClient.getMembershipNetworkNodeId(appOwnerId, appName)).thenReturn(Sets.newHashSet(appOwnerId));
        if (processNetworkId != null) {
            when(tokenClient.getProcessNetworkMembershipNetworkNodeIds(processNetworkId))
                    .thenReturn(Sets.newHashSet(appOwnerId));
            if (processTeamMemberships != null) {
                when(tokenClient.getProcessNetworkMemberships()).thenReturn(List.of(new ProcessNetworkMembershipImpl()
                        .withProcessNetworkId(processNetworkId).withPartnerNetworkNodeIds(processTeamMemberships)));
            }
        } else {
            when(tokenClient.getMembershipNetworkNodeId(appOwnerId, appName))
                    .thenReturn(Sets.newHashSet(appOwnerId));
            if (processTeamMemberships != null) {
                when(tokenClient.getApplicationMemberships()).thenReturn(List.of(new ApplicationMembershipImpl()
                        .withApplicationOwnerNetworkNodeId(appOwnerId).withApplicationName(appName)
                        .withPartnerNetworkNodeIds(processTeamMemberships)));
            }
        }
        when(tokenClient.getNetworkNodeId()).thenReturn(appOwnerId);
        when(tokenClient.getUserId()).thenReturn("Test-User-Id");
        when(tokenClient.getAgentId()).thenReturn("Test-Agent-Id");
        return tokenClient;
    }

    public static TLAuthzTokenClient mockPartnerMemberships(String appOwnerId, String appName,
                                                            String partnerNetworkNodeId, String processNetworkId) {
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        when(tokenClient.getMembershipNetworkNodeId(appOwnerId, appName))
                .thenReturn(Sets.newHashSet(partnerNetworkNodeId));
        if (processNetworkId != null) {
            when(tokenClient.getProcessNetworkMembershipNetworkNodeIds(processNetworkId))
                    .thenReturn(Sets.newHashSet(partnerNetworkNodeId));
        }
        when(tokenClient.getNetworkNodeId()).thenReturn(partnerNetworkNodeId);
        return tokenClient;
    }
}
