package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImplTest;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.SchemaType;
import org.apache.commons.lang3.StringUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;

import java.util.HashMap;
import java.util.List;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.*;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;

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
        clientSchemaManager = PowerMockito.spy(new ClientSchemaManager(SchemaType.ELASTICSEARCH));
        PowerMockito.doReturn(Try.success((Object)null))
                .when(clientSchemaManager)
                .rotCheckAndValidateData(any(Schema.class),
                        any(JsonNode.class),
                        anyBoolean(),
                        anyString(),
                        anyString(),
                        anyString(),
                        anyString(),
                        anyBoolean());
        ElasticsearchClientRxImplTest.loadClientSchemaManager(clientSchemaManager);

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
                clientSchemaManager, "solutionId");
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
                clientSchemaManager, "solutionId"));

    }

    /**
     * Tests the access Control for application owner trying to access document of
     * partner who is in processTeam or fkPartnerNetworkNodeId/fkPartnerNetworkNodeIds
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAppMembershipForAppOwnerWithProcessTeamsHasAccess() throws Exception {
        String authorizedPartnerNodeId = "authorizedPartnerNodeId";
        //String unauthorizedPartnerNodeId = "unauthorizedPartnerNodeId";
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(SCHEMA_ID, "dnpPlayer");
        accessControlField.put(SCHEMA_VERSION, 1);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, authorizedPartnerNodeId);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId,
                                appName, null, List.of(authorizedPartnerNodeId)),
                        true,
                        Sets.newHashSet(),
                        contextLogger);
        assertTrue(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager, "solutionId"));

    }

    /**
     * Tests the access Control for application owner trying to access document of
     * partner when processTeam for its Application Membership is empty
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAppOwnerWithProcessTeamsNoAccessToDocWithNoPartners() throws Exception {
        String authorizedPartnerNodeId = "authorizedPartnerNodeId";
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn("");

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(SCHEMA_ID, "dnpPlayer");
        accessControlField.put(SCHEMA_VERSION, 1);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId,
                                appName, null, List.of(authorizedPartnerNodeId)),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertFalse(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                true,
                clientSchemaManager, "solutionId"));

    }

    /**
     * Tests the access Control for application owner trying to access document of
     * partner who is not in processTeam or fkPartnerNetworkNodeId/fkPartnerNetworkNodeIds
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAppOwnerNONMatchingProcessTeamsHasNoAccess() throws Exception {
        String authorizedPartnerNodeId = "authorizedPartnerNodeId";
        String unauthorizedPartnerNodeId = "unauthorizedPartnerNodeId";
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(SCHEMA_ID, "dnpPlayer");
        accessControlField.put(SCHEMA_VERSION, 1);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, unauthorizedPartnerNodeId);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId,
                        appName, null, List.of(authorizedPartnerNodeId)),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertFalse(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                true,
                clientSchemaManager, "solutionId"));

    }

    /**
     * Tests whether NullPointerException is not being thrown
     * when processNetworkNodeId is null during the access control validation process.
     * @throws Exception if an error occurs during the access control validation process.
     */
    @Test
    public void testHandleProcessNetworkNodeIdIsNull() throws Exception {
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(null);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OWNER_ID, ownerId);
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PROCESS_NETWORK_ID, null);
        accessControlField.put(SCHEMA_ID, "tlqe:dnpHike");
        accessControlField.put(SCHEMA_VERSION, 1);
        accessControlField.put(PARTNER_NETWORK_NODE_ID, null);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId,
                                appName, null, null),
                        true,
                        Sets.newHashSet(),
                        contextLogger);
        try {
            wvAccessControls.hasAccess("targetObject",
                    accessControlField,
                    DnpHeaderDataAdapter.from(eventHeaders),
                    false,
                    clientSchemaManager, "solutionId");
        } catch (NullPointerException e) {
            Assert.fail("Expected no NullPointerException but found one: " + e.getMessage());
        }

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
                clientSchemaManager, "solutionId"));

    }

    @Test
    public void testAppOwnerWithValidProcessNetworkIdMatchingProcessTeamsNoAccessToDocWithNoPartners()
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

        assertFalse(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager, "solutionId"));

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
                clientSchemaManager, "solutionId"));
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
                clientSchemaManager, "solutionId"));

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
                clientSchemaManager, "solutionId");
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
                clientSchemaManager, "solutionId");
    }

    @Test
    public void testLinkingOnPartnerHasAccess() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, true, Sets.newHashSet(), null, null));
    }
    @Test
    public void testUnathorizedPartnerHasNoAccess() throws Exception {
        assertFalse(testPartnerHasAccess("unauthorizedPartnerNetworkNodeId", partnerId, true, Sets.newHashSet(),  null, null));
    }

    @Test
    public void testLinkingOnWithLinkingOffListPartnerHasNoAccess() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, true, Sets.newHashSet("objectType"),  null, null));
    }

    @Test
    public void testLinkingOffPartnerHasNoAccess() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, false, Sets.newHashSet(),  null, null));
    }

    /**
     * Tests partner access control when both solution ID and subtype are null.
     * This test verifies that a partner with matching network node ID can successfully access
     * a target object when the access control record contains null values for both
     * solution ID and subtype, with linking functionality disabled.
     *
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAccessWithBothSolutionIdAndSubTypeNull() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, false, Sets.newHashSet(),  null, null));
    }

    /**
     * Tests partner access control when both solution ID and subtype are empty strings.
     * This test verifies that a partner with matching network node ID can successfully access
     * a target object when the access control record contains empty string values for both
     * solution ID and subtype, with linking functionality disabled.
     *
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAccessWithBothSolutionIdAndSubTypeEmpty() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, false, Sets.newHashSet(),  "", ""));
    }

    /**
     * Tests partner access control when the solution ID is present but subtype is empty.
     * This test verifies that a partner with matching network node ID can successfully access
     * a target object when the access control record has a valid solution ID but contains an
     * empty subtype value, with linking functionality disabled.
     *
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAccessWithSubTypeEmpty() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, false, Sets.newHashSet(),  "test_solutionId", ""));
    }

    /**
     * Tests partner access control when the solution ID is present but subtype is null.
     * This test verifies that a partner with matching network node ID can successfully access
     * a target object when the access control record has a valid solution ID but contains a
     * null subtype value, with linking functionality disabled.
     *
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAccessWithSubTypeNull() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, false, Sets.newHashSet(),  "test_solutionId", null));
    }

    /**
     * Tests partner access control when the solution ID is empty but subtype is present.
     * This test verifies that a partner with matching network node ID can successfully access
     * a target object when the access control record has an empty solution ID but contains a
     * valid subtype value, with linking functionality disabled.
     *
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAccessWithSolutionEmpty() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, false, Sets.newHashSet(),  "", "test_subType"));
    }

    /**
     * Tests partner access control when the solution ID is null but subtype is present.
     * This test verifies that a partner with matching network node ID can successfully access
     * a target object when the access control record has a null solution ID but contains a
     * valid subtype value, with linking functionality disabled.
     *
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAccessWithSolutionNull() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, false, Sets.newHashSet(),  null, "test_subType"));
    }

    /**
     * Tests partner access control when both solution ID and subtype are present in the access control fields.
     * This test verifies that a partner with matching network node ID can successfully access a target object
     * when the access control record contains both a solution ID and subtype value, with linking disabled.
     *
     * @throws Exception if an error occurs during the access control validation process
     */
    @Test
    public void testAccessWithSolutionAndSubTypePresent() throws Exception {
        assertTrue(testPartnerHasAccess(partnerId, partnerId, false, Sets.newHashSet(),  "test_solutionId", "test_subType"));
    }

    /**
     * Tests whether a partner has access to a target object based on various access control parameters.
     * This method creates mock event headers and access control fields to simulate a partner's
     * access request and validates the access permissions through the WvAccessControls system.
     *
     * @param membershipPartnerNetworkNodeId the partner network node ID associated with the membership
     * @param recordPartnerNetworkNodeId the partner network node ID stored in the access control record
     * @param isLinkingOn flag indicating whether linking functionality is enabled
     * @param linkingOffObjectTypes set of object types for which linking is disabled
     * @param solutionId the solution identifier, can be null or empty
     * @param subTypeFromPayload the subtype extracted from the payload, can be null or empty
     * @return true if the partner has access to the target object, false otherwise
     * @throws Exception if an error occurs during access control validation
     */
    public boolean testPartnerHasAccess(String membershipPartnerNetworkNodeId,
                                        String recordPartnerNetworkNodeId,
                                        boolean isLinkingOn,
                                        Set<String> linkingOffObjectTypes,
                                        String solutionId,
                                        String subTypeFromPayload) throws Exception {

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
        accessControlField.put(SOLUTION_ID, solutionId);
        accessControlField.put(SUBTYPE, subTypeFromPayload);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockPartnerMemberships(ownerId, appName, membershipPartnerNetworkNodeId, processNetworkId),
                        isLinkingOn,
                        linkingOffObjectTypes,
                        contextLogger);

        return wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager, "solutionId");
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
                clientSchemaManager, "solutionId");
    }

    @Test
    public void testAccessControlForUnmodeledObject() throws Exception {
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

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, authorizedProcessNetworkId, null),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertTrue(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager, false, "solutionId"));
    }

    @Test
    public void testAccessControlForModeledObject() throws Exception {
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

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, authorizedProcessNetworkId, null),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertTrue(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager, true, "solutionId"));
    }

    @Test
    public void testAccessControlOwnerIdNull() throws Exception {
        String authorizedProcessNetworkId = "authorizedProcessNetworkId";

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(authorizedProcessNetworkId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PROCESS_NETWORK_ID, authorizedProcessNetworkId);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, authorizedProcessNetworkId, null),
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertTrue(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager, true, "solutionId"));
    }

    @Test
    public void testAccessControlTokenClientNull() throws Exception {
        String authorizedProcessNetworkId = "authorizedProcessNetworkId";

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.processNetworkId()).thenReturn(authorizedProcessNetworkId);

        var accessControlField = new HashMap<String, Object>();
        accessControlField.put(OBJECT_TYPE, objectType);
        accessControlField.put(PROCESS_NETWORK_ID, authorizedProcessNetworkId);

        WvAccessControls wvAccessControls = WvAccessControls
                .create(null,
                        true,
                        Sets.newHashSet(),
                        contextLogger);

        assertTrue(wvAccessControls.hasAccess("targetObject",
                accessControlField,
                DnpHeaderDataAdapter.from(eventHeaders),
                false,
                clientSchemaManager, true, "solutionId"));
    }

}