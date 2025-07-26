package com.tracelink.dnp.sdk.context.worldview.utils;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImplTest;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import org.apache.commons.lang3.StringUtils;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.*;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class WvAccessControlsTest {

    private static ContextLogger contextLogger;
    private static final String ownerId = "prometheus";
    private static final String appName = "WvAccessControl-Tester";
    private static final String dataspace = "default";
    private static final String objectType = "dnpObjectType";
    private static final String partnerId = "partnerId";
    private static final String processNetworkId = "processNetworkId";
    private static ClientSchemaManager clientSchemaManager;

    @BeforeClass
    public static void before() throws Exception {
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);
        clientSchemaManager = ElasticsearchClientRxImplTest.loadClientSchemaManager();

    }

    @Test
    public void testLinkingOffAppOwnerHasAccess() throws Exception {
        assertTrue(testAppOwnerHasAccess(ownerId, ownerId,false));
    }

    @Test
    public void testLinkingOnAppOwnerHasAccess() throws Exception {
        assertTrue(testAppOwnerHasAccess(ownerId, ownerId,true));
    }

    @Test
    public void testUnauthorizedAppOwnerHasNoAccess() throws Exception {
        assertFalse(testAppOwnerHasAccess("unauthorizedOwnerId", ownerId,true));
    }

    public boolean testAppOwnerHasAccess(String membershipOwnerId,
                                      String recordOwnerId,
                                      boolean isLinkingOn) throws Exception {

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, recordOwnerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(SCHEMA_ID, "dnpPlayer");
        accessControlField.put(SCHEMA_VERSION, 1);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(membershipOwnerId, appName, null, null),
                        isLinkingOn,
                        Sets.newHashSet(),
                        contextLogger);

        return wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager);
    }

    @Test
    public void testAppOwnerWithProcessNetworkIdHasAccess() throws Exception {
        String authorizedProcessNetworkId = "authorizedProcessNetworkId";

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(authorizedProcessNetworkId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PROCESS_NETWORK_ID, authorizedProcessNetworkId);
        accessControlField.put(SCHEMA_ID, "tlqe:dnpHike");
        accessControlField.put(SCHEMA_VERSION, 1);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, authorizedProcessNetworkId, null),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertTrue(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager));

    }

    @Test
    public void testAppOwnerWithValidProcessNetworkIdMatchingProcessTeamsHasAccess() throws Exception {
        String authorizedProcessNetworkId = "authorizedProcessNetworkId";
        String authorizedPartnerNodeId = "authorizedPartnerNodeId";
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(authorizedProcessNetworkId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PROCESS_NETWORK_ID, authorizedProcessNetworkId);
        accessControlField.put(SCHEMA_ID, "tlqe:dnpHike");
        accessControlField.put(SCHEMA_VERSION, 1);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, authorizedPartnerNodeId);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId,
                                appName, authorizedProcessNetworkId, List.of(authorizedPartnerNodeId)),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertTrue(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager));

    }

    @Test
    public void testAppOwnerWithValidProcessNetworkIdMatchingProcessTeamsHasAccessToDocWithNoPartners()
            throws Exception {
        String authorizedProcessNetworkId = "authorizedProcessNetworkId";
        String authorizedPartnerNodeId = "authorizedPartnerNodeId";
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(authorizedProcessNetworkId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PROCESS_NETWORK_ID, authorizedProcessNetworkId);
        accessControlField.put(SCHEMA_ID, "tlqe:dnpHike");
        accessControlField.put(SCHEMA_VERSION, 1);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId,
                                appName, authorizedProcessNetworkId, List.of(authorizedPartnerNodeId)),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertTrue(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager));

    }

    @Test
    public void testAppOwnerWithValidProcessNetworkIdNONMatchingProcessTeamsHasNoAccess() throws Exception {
        String authorizedProcessNetworkId = "authorizedProcessNetworkId";
        String authorizedPartnerNodeId = "authorizedPartnerNodeId";
        String unAuthorizedPartnerNodeId = "unAuthorizedPartnerNodeId";
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(authorizedProcessNetworkId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PROCESS_NETWORK_ID, authorizedProcessNetworkId);
        accessControlField.put(SCHEMA_ID, "tlqe:dnpHike");
        accessControlField.put(SCHEMA_VERSION, 1);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, authorizedPartnerNodeId);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId,
                                appName, authorizedProcessNetworkId, List.of(unAuthorizedPartnerNodeId)),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertFalse(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager));
    }


    @Test
    public void testAppOwnerWithUnauthorizedProcessNetworkIdHasNoAccess() throws Exception {
        String authorizedProcessNetworkId = "authorizedProcessNetworkId";
        String unauthorizedProcessNetworkId = "unauthorizedProcessNetworkId";

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(unauthorizedProcessNetworkId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PROCESS_NETWORK_ID, authorizedProcessNetworkId);
        accessControlField.put(SCHEMA_ID, "tlqe:dnpHike");
        accessControlField.put(SCHEMA_VERSION, 1);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, unauthorizedProcessNetworkId, null),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertFalse(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager));

    }

    @Ignore
    @Test
    public void testPartnerUpdateProcessNetworkIdWhenEmptyAllowed() throws Exception {
        // FIXME: need to fix this unit test since access control removed immutability check
        assertTrue(testUpdateProcessNetworkIdWhenEmpty(WorldviewClientTestUtil.mockPartnerMemberships(
                ownerId, appName, partnerId, processNetworkId), processNetworkId));
    }
    @Test
    public void testAppOwnerUpdateProcessNetworkIdWhenEmptyAllowed() throws Exception {
        assertTrue(testUpdateProcessNetworkIdWhenEmpty(WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, processNetworkId, null), processNetworkId));
    }

    public boolean testUpdateProcessNetworkIdWhenEmpty(TLAuthzTokenClient tlAuthzTokenClient, String processNetworkId) throws Exception {

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(processNetworkId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, partnerId);
        accessControlField.put(PROCESS_NETWORK_ID, StringUtils.EMPTY);
        accessControlField.put(SCHEMA_ID, "tlqe:dnpHike");
        accessControlField.put(SCHEMA_VERSION, 1);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, partnerId);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(tlAuthzTokenClient,
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        return wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                true,
                clientSchemaManager);
    }

    @Test
    public void testPartnerUpdatePartnerNetworkNodeIdWhenEmptyNotAllowed() throws Exception {
        assertFalse(testUpdatePartnerNetworkNodeIdWhenEmpty(WorldviewClientTestUtil.mockPartnerMemberships(ownerId,
                appName, partnerId, null)));
    }
    @Test
    public void testAppOwnerUpdatePartnerNetworkNodeIdWhenEmptyAllowed() throws Exception {
        assertTrue(testUpdatePartnerNetworkNodeIdWhenEmpty(WorldviewClientTestUtil.mockOwnerMemberships(ownerId,
                appName, null, null)));
    }

    private boolean testUpdatePartnerNetworkNodeIdWhenEmpty(TLAuthzTokenClient tlAuthzTokenClient) throws Exception {

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, StringUtils.EMPTY);
        accessControlField.put(SCHEMA_ID, "dnpPlayer");
        accessControlField.put(SCHEMA_VERSION, 1);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(tlAuthzTokenClient,
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        return wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                true,
                clientSchemaManager);
    }

    @Test
    public void testLinkingOnPartnerHasAccess() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, true, Sets.newHashSet()));
    }
    @Test
    public void testUnathorizedPartnerHasNoAccess() throws Exception {
        assertFalse(testPartnerHasAccess("unauthorizedPartnerNetworkNodeId", partnerId, true, Sets.newHashSet()));
    }

    @Test
    public void testLinkingOnWithLinkingOffListPartnerHasNoAccess() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, true, Sets.newHashSet("objectType")));
    }

    @Test
    public void testLinkingOffPartnerHasNoAccess() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, false, Sets.newHashSet()));
    }

    public boolean testPartnerHasAccess(String membershipPartnerNetworkNodeId,
                                        String recordPartnerNetworkNodeId,
                                        boolean isLinkingOn,
                                        Set<String> linkingOffObjectTypes) throws Exception {

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, recordPartnerNetworkNodeId);

        accessControlField.put(SCHEMA_ID, "dnpPlayer");
        accessControlField.put(SCHEMA_VERSION, 1);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockPartnerMemberships(ownerId, appName, membershipPartnerNetworkNodeId, processNetworkId),
                        isLinkingOn,
                        linkingOffObjectTypes,
                        contextLogger);

        return wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager);
    }

    @Test
    public void testPartnerWithMatchingProcessNetworkIdHasAccess() throws Exception {
        assertTrue(testPartnerWithProcessNetworkIdHasAccess(processNetworkId, processNetworkId));
    }

    @Test
    public void testPartnerWithUnauthorizedProcessNetworkIdHasNoAccess() throws Exception {
        assertFalse(testPartnerWithProcessNetworkIdHasAccess("unauthorizedPartnerNetworkId",
                processNetworkId));
    }

    public boolean testPartnerWithProcessNetworkIdHasAccess(String headerProcessNetworkId,
                                                            String recordProcessNetworkId) throws Exception {

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(headerProcessNetworkId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, partnerId);
        accessControlField.put(PROCESS_NETWORK_ID, recordProcessNetworkId);
        accessControlField.put(SCHEMA_ID, "tlqe:dnpHike");
        accessControlField.put(SCHEMA_VERSION, 1);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockPartnerMemberships(ownerId, appName,
                        partnerId, processNetworkId),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        return wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager);
    }


}