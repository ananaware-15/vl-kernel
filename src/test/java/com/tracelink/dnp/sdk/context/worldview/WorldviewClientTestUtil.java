package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public final class WorldviewClientTestUtil {

    public static TLAuthzTokenClient mockOwnerMemberships(String appOwnerId, String appName, String processNetworkId) {
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        when(tokenClient.getMembershipNetworkNodeId(appOwnerId, appName)).thenReturn(Sets.newHashSet(appOwnerId));
        if (processNetworkId != null) {
            when(tokenClient.getProcessNetworkMembershipNetworkNodeIds(processNetworkId)).thenReturn(Sets.newHashSet(appOwnerId));
        }
        when(tokenClient.getNetworkNodeId()).thenReturn(appOwnerId);
        return tokenClient;
    }

    public static TLAuthzTokenClient mockPartnerMemberships(String appOwnerId, String appName, String partnerNodeId, String processNetworkId) {
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        when(tokenClient.getMembershipNetworkNodeId(appOwnerId, appName)).thenReturn(Sets.newHashSet(partnerNodeId));
        if (processNetworkId != null) {
            when(tokenClient.getProcessNetworkMembershipNetworkNodeIds(processNetworkId)).thenReturn(Sets.newHashSet(partnerNodeId));
        }
        when(tokenClient.getNetworkNodeId()).thenReturn(partnerNodeId);
        return tokenClient;
    }
}
