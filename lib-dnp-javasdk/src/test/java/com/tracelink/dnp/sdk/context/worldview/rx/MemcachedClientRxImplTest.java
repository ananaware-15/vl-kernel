package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.model.context.ReadContext;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PARTNER_NETWORK_NODE_IDS;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.PROCESS_NETWORK_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_ID;
import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.SCHEMA_VERSION;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Schedulers.class})
public class MemcachedClientRxImplTest {

    @Rule
    public final TestName name = new TestName();

    private static MemcachedClientDelegate memcachedClientDelegate;
    private static ContextLogger contextLogger;
    private static WvAccessControls ownerWvAccessControlsMock;
    private static final String defaultAppName = "MemcachedClientRxImplTest";
    private static final String defaultDataspace = "default";
    private static final String defaultOwnerId = "owner1";
    private static final String defaultContextualOwnerId = "contextualOwnerId";
    private static final String defaultPartnerNodeId = "partnerNodeId1";
    private static final String defaultProcessNetworkId = "processNetworkId1";

    //class being tested
    private static MemcachedClientRxImpl memcachedClientRxBeingTested;
    private static DataLoader dataLoader;

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImplTest.class.getSimpleName());
        System.out.println("*************************************************************");

        //turn on access control
        WorldviewDatabaseUtils.setEnableAccessControl(true);
        //create the module context
        ModuleContext moduleContext = mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(MemcachedClientRxImplTest.class, moduleContext);

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(defaultAppName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(defaultDataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(defaultOwnerId);
        Mockito.when(eventHeaders.contextualOwner()).thenReturn(defaultContextualOwnerId);

        ownerWvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        TLAuthzTokenClient tokenClient = WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null, null);

        ownerWvAccessControlsMock = WvAccessControls.create(
                tokenClient,
                true,
                Sets.newHashSet(),
                contextLogger,
                false
        );

        TestUtils.setupMicrometerMetrics();

        memcachedClientDelegate = mock(MemcachedClientDelegate.class);
        SolutionClientImpl solutionClient = mock(SolutionClientImpl.class);
        when(solutionClient.id()).thenReturn("solutionId");
        memcachedClientRxBeingTested = MemcachedClientRxImpl.getMemcacheClientRx(
                contextLogger,
                ModuleContext.builder().build(),
                memcachedClientDelegate,
                DnpHeaderDataAdapter.from(eventHeaders),
                loadSchemaValidator(),
                ownerWvAccessControlsMock,
                solutionClient);

        dataLoader = mock(DataLoader.class);
        TestUtils.setupThreading();
    }

    /*
     * I am owner1 using appX owned by owner1.
     * I try to access document created by appX, owned by owner1.
     * Doc identifies no partnerNetworkNodeId
     * I am allowed access because I am the owner of the app and the doc
     */
    @Test
    public void test_GetWithLoad_Owner_AccessAllowed() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00001"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        Single<Map<String, String>> result = memcachedClientRxBeingTested.getWithLoader(Set.of(), dataLoader, contextLogger,
                RequestAccessControl.builder(defaultOwnerId, true, new HashSet<>(), false));
        result.test().assertNoErrors().assertResult(testDocs);
    }

    /*
     * I am partner2 using appX owned by owner1.
     * linking is on
     * I try to access document created by appX, owned by owner1.
     * Doc identifies partnerNetworkNodeId as partner2.
     * I am allowed access to doc 00003 because I am partner2 and I am listed partner in the doc
     * but doc 00002 is filtered since I don't have access.
     */
    @Test
    public void test_GetWithLoad_Partner_LinkingOn_AccessAllowed() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        //ownerId is owner1, partner2 is listed as partnerNetworkdNodeId in doc 00003
        TLAuthzTokenClient tlAuthzTokenClientMock = WorldviewClientTestUtil.mockPartnerMemberships("owner1",
                defaultAppName,
                "partner2",
                defaultProcessNetworkId);
        WvAccessControls partner1WvAccessControl = WvAccessControls.create(
                tlAuthzTokenClientMock,
                true,
                Sets.newHashSet(),
                contextLogger);

        MemcachedClientRxImpl memcachedClientRxToTest = createMemcachedClient(defaultAppName, defaultDataspace,
                defaultOwnerId, partner1WvAccessControl, null);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00003") || e.getKey().equals("00002"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        Single<Map<String, String>> result = memcachedClientRxToTest.getWithLoader(Set.of(), dataLoader, contextLogger,
                RequestAccessControl.builder(defaultOwnerId, true, new HashSet<>(), false)
                        .withAppMembershipNetworkNodeIds(tlAuthzTokenClientMock.getMembershipNetworkNodeId(defaultOwnerId, defaultAppName))
                        .withProcessNetworkInfo(defaultProcessNetworkId, tlAuthzTokenClientMock.getProcessNetworkMembershipNetworkNodeIds(defaultProcessNetworkId)));
        result.test().assertNoErrors().assertValue(v ->
        {
            return v.size() == 1 && v.containsKey("00003");
        });
    }

    /*
     * I am not the owner of appX
     * I try to access document owned by owner1.
     * linking is off, so partnerships don't matter, doc filtered since I am not owner1
     */
    @Test
    public void test_GetWithLoad_NotOwner_LinkingOff_AccessDenied() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        //owner1 owns the doc, partner1 is listed as partner in the doc. We are neither so should be denied.
        WvAccessControls wvAccessControl = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships("notTheOwner",
                        defaultAppName,
                        defaultProcessNetworkId, null),
                false,
                Sets.newHashSet(),
                contextLogger);


        MemcachedClientRxImpl memcachedClientRxToTest = createMemcachedClient(defaultAppName, defaultDataspace,
                "notTheOwner", wvAccessControl, null);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00003"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = mock(ReadContext.class);
        Single<Map<String, String>> result = memcachedClientRxToTest.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));
        result.test().assertNoErrors().assertValue(v -> v.isEmpty());
    }

    /*
     * I am partner3 using appX owned by owner1.
     * I try to access document created by appX, owned by owner1.
     * Doc identifies partnerNetworkNodeId as partner2.
     * Access to partner3 is denied since I am not partner2.
     */
    @Test
    public void test_GetWithLoad_DifferentPartner_LinkingOn_AccessDenied() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        //partner3 is not a partnerNetworkNodeId in doc 00003 so access denied for partner3
        WvAccessControls partner1WvAccessControl = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships("owner1",
                        defaultAppName,
                        "partner3",
                        defaultProcessNetworkId),
                true,
                Sets.newHashSet(),
                contextLogger);

        MemcachedClientRxImpl memcachedClientRxToTest = createMemcachedClient(defaultAppName, defaultDataspace,
                defaultOwnerId, partner1WvAccessControl, null);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00003"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = mock(ReadContext.class);
        Single<Map<String, String>> result = memcachedClientRxToTest.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));
        result.test().assertNoErrors().assertValue(v -> v.isEmpty());
    }


    @Test
    public void test_GetWithLoad_ProcessNetwork_AccessDenied() throws Exception {

        //data for doc 00004 has processNetworkId = "processNetworkId1"
        // we should get access denied using processNetworkId2
        String processNetworkId = "processNetworkId2";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );


        MemcachedClientRxImpl memcachedClientRx = createMemcachedClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                processNetworkId);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00004"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));


        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = mock(ReadContext.class);
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));

        result.test().assertNoErrors().assertValue(v -> v.isEmpty());
    }

    @Test
    public void test_GetWithLoad_ProcessNetwork_AccessAllowed() throws Exception {

        //data for doc 00004 has processNetworkId = "processNetworkId1"
        // we should get access allowed using processNetworkId1
        String processNetworkId = "processNetworkId1";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        MemcachedClientRxImpl memcachedClientRx = createMemcachedClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                processNetworkId);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00004"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = mock(ReadContext.class);
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));

        result.test().assertNoErrors().awaitTerminalEvent();
    }

    @Test
    public void test_ApplicationMembership_MultiplePartners_AccessDenied() throws Exception {
        String processNetworkId = "processNetworkId1";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );


        MemcachedClientRxImpl memcachedClientRx = createMemcachedClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                processNetworkId);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00005"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));


        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = new ReadContext();
        readContext.setLinking(true);
        readContext.setProcessNetworkId(processNetworkId);
        readContext.setRequesterMemberships(Set.of("partner9", "partner10")); //not part of the data which should cause access denied.
        readContext.setOwnerId("owner1");
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));

        Assert.assertEquals(0, result.blockingGet().size());
    }

    @Test
    public void test_ApplicationMembership_MultiplePartners_ButTestSinglePartnerField_AccessAllowed() throws Exception {
        String processNetworkId = "processNetworkId1";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );


        MemcachedClientRxImpl memcachedClientRx = createMemcachedClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                processNetworkId);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00005"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));


        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = new ReadContext();
        readContext.setLinking(true);
        readContext.setProcessNetworkId(processNetworkId);
        readContext.setRequesterMemberships(Set.of("partner2"));
        readContext.setOwnerId("owner1");
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));

        Assert.assertEquals(1, result.blockingGet().size());
    }

    @Test
    public void test_ApplicationMembership_MultiplePartners_AccessAllowed() throws Exception {
        String processNetworkId = "processNetworkId1";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );


        MemcachedClientRxImpl memcachedClientRx = createMemcachedClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                processNetworkId);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00005"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));


        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = new ReadContext();
        readContext.setLinking(true);
        readContext.setProcessNetworkId(processNetworkId);
        readContext.setRequesterMemberships(Set.of("partner1"));
        readContext.setOwnerId("owner1");
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));

        Assert.assertEquals(1, result.blockingGet().size());
    }

    @Test
    public void test_GetWithLoad_ProcessNetwork_MultiplePartners_AccessDenied() throws Exception {
        String processNetworkId = "processNetworkId1";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );


        MemcachedClientRxImpl memcachedClientRx = createMemcachedClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                processNetworkId);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00006"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));


        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = new ReadContext();
        readContext.setLinking(true);
        readContext.setProcessNetworkId(processNetworkId);
        readContext.setProcessNetworkMemberships(Set.of("partner9"));
        readContext.setOwnerId("owner1");
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));

        Assert.assertEquals(0, result.blockingGet().size());
    }

    @Test
    public void test_GetWithLoad_ProcessNetwork_MultiplePartners_AccessAllowed() throws Exception {
        String processNetworkId = "processNetworkId1";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );


        MemcachedClientRxImpl memcachedClientRx = createMemcachedClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                processNetworkId);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00006"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));


        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = new ReadContext();
        readContext.setLinking(true);
        readContext.setProcessNetworkId(processNetworkId);
        readContext.setProcessNetworkMemberships(Set.of("partner1"));
        readContext.setOwnerId("owner1");
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));

        Assert.assertEquals(1, result.blockingGet().size());
    }

    @Test
    public void test_GetWithLoad_ProcessNetwork_MultiplePartnersWrongProcessNetwork_AccessDenied() throws Exception {

        //data for doc 00006 has processNetworkId = "processNetworkId1"
        // we should get access denied using processNetworkId2
        String processNetworkId = "processNetworkId2";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );


        MemcachedClientRxImpl memcachedClientRx = createMemcachedClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                processNetworkId);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00006"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));


        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = new ReadContext();
        readContext.setLinking(true);
        readContext.setProcessNetworkId(processNetworkId);
        readContext.setProcessNetworkMemberships(Set.of("partner1"));
        readContext.setOwnerId("owner1");
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));

        Assert.assertEquals(0, result.blockingGet().size());
    }

    @Test
    public void test_GetWithLoad_ProcessNetwork_MultiplePartnersProvided_ButTestSinglePartnerField_AccessAllowed() throws Exception {
        String processNetworkId = "processNetworkId1";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );


        MemcachedClientRxImpl memcachedClientRx = createMemcachedClient(defaultAppName,
                defaultDataspace,
                defaultOwnerId,
                wvAccessControlsMock,
                processNetworkId);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00006"))
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));


        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        ReadContext readContext = new ReadContext();
        readContext.setLinking(true);
        readContext.setProcessNetworkId(processNetworkId);
        readContext.setProcessNetworkMemberships(Set.of("partner9", "partner10", "partner2"));
        readContext.setOwnerId("owner1");
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), dataLoader, contextLogger,
                prepareRequestAccessControlBuilder(readContext));

        Assert.assertEquals(1, result.blockingGet().size());
    }

    private static Map<String, Object> getAccessControlFields(Map<String, Object> cachedDoc) {
        String payload = (String) cachedDoc.get("payload");
        var payloadMap = com.tracelink.dnp.utils.parser.Json.decodeValue(payload, Map.class).get();

        String ownerId = payloadMap.get(OWNER_ID).toString();
        String schemaId = payloadMap.containsKey(SCHEMA_ID)
                ? payloadMap.get(SCHEMA_ID).toString()
                : payloadMap.get("schema-" + SCHEMA_ID).toString();
        String schemaVersion = payloadMap.containsKey(SCHEMA_VERSION)
                ? payloadMap.get(SCHEMA_VERSION).toString()
                : payloadMap.get("schema-" + SCHEMA_VERSION).toString();

        Map<String, Object> accessControlFields =
                new HashMap<>(Map.of(OWNER_ID, ownerId, SCHEMA_ID, schemaId, SCHEMA_VERSION, schemaVersion));

        var dataMap = (HashMap<String, String>) (payloadMap.get("data"));
        if (dataMap.get(PARTNER_NETWORK_NODE_ID) != null) {
            accessControlFields.put(PARTNER_NETWORK_NODE_ID, dataMap.get(PARTNER_NETWORK_NODE_ID));
        }
        if (dataMap.get(PARTNER_NETWORK_NODE_IDS) != null) {
            accessControlFields.put(PARTNER_NETWORK_NODE_IDS, dataMap.get(PARTNER_NETWORK_NODE_IDS));
        }
        if (dataMap.get(PROCESS_NETWORK_ID) != null) {
            accessControlFields.put(PROCESS_NETWORK_ID, dataMap.get(PROCESS_NETWORK_ID));
        }

        return accessControlFields;
    }

    public Map<String, String> mockMemcachedResults() {
        // load user objects from a local json file
        String userDataStr1 = ResourceUtils.loadResource("/data/cache/dnp-user-00001-ac-owner1.json");
        String userDataStr2 = ResourceUtils.loadResource("/data/cache/dnp-user-00002-ac-owner2.json");
        String userDataStr3 = ResourceUtils.loadResource("/data/cache/dnp-user-00003-ac-owner1-partner2.json");
        String userDataStr4 = ResourceUtils.loadResource("/data/cache/dnp-user-00004-ac-owner1-partner2-processnetwork1.json");
        String userDataStr5 = ResourceUtils.loadResource("/data/cache/dnp-user-00005-ac-owner1-multiplePartners.json");
        String userDataStr6 = ResourceUtils.loadResource("/data/cache/dnp-user-00006-ac-owner1-multiplePartners-processnetwork1.json");

        List<String> dataPks = List.of("00001", "00002", "00003", "00004", "00005", "00006");

        Map userDataMap1 = Map.of("primaryKey", dataPks.get(0), "payload", userDataStr1);
        Map userDataMap2 = Map.of("primaryKey", dataPks.get(1), "payload", userDataStr2);
        Map userDataMap3 = Map.of("primaryKey", dataPks.get(2), "payload", userDataStr3);
        Map userDataMap4 = Map.of("primaryKey", dataPks.get(3), "payload", userDataStr4);
        Map userDataMap5 = Map.of("primaryKey", dataPks.get(4), "payload", userDataStr5);
        Map userDataMap6 = Map.of("primaryKey", dataPks.get(5), "payload", userDataStr6);

        Map<String, String> mockResults =
                Map.of(dataPks.get(0), JsonObject.of(userDataMap1).toString(),
                        dataPks.get(1), JsonObject.of(userDataMap2).toString(),
                        dataPks.get(2), JsonObject.of(userDataMap3).toString(),
                        dataPks.get(3), JsonObject.of(userDataMap4).toString(),
                        dataPks.get(4), JsonObject.of(userDataMap5).toString(),
                        dataPks.get(5), JsonObject.of(userDataMap6).toString());


        return mockResults;
    }

    private static MemcachedClientRxImpl createMemcachedClient(String appName,
                                                               String dataspace,
                                                               String ownerId,
                                                               WvAccessControls wvAccessControls,
                                                               String processNetworkId) throws Exception {

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        if (processNetworkId != null) {
            Mockito.when(eventHeaders.processNetworkId()).thenReturn(processNetworkId);
        } else {
            Mockito.when(eventHeaders.processNetworkId()).thenReturn(null);
        }

        TestUtils.setupMicrometerMetrics();
        SolutionClientImpl solutionClient = mock(SolutionClientImpl.class);
        when(solutionClient.id()).thenReturn("solutionId");
        return MemcachedClientRxImpl.getMemcacheClientRx(
                contextLogger,
                ModuleContext.builder().build(),
                memcachedClientDelegate,
                DnpHeaderDataAdapter.from(eventHeaders),
                loadSchemaValidator(),
                wvAccessControls,
                solutionClient);
    }

    public static ClientSchemaManager loadSchemaValidator() throws Exception {
        // initialize the schema validator
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);

        // load the schemas for these tests
        var schemas = List.of(
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-owner.v1.json"),
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-owner-partner.v1.json"),
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-owner-partner-process.v1.json"),
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-owner-multiplepartner.v1.json"),
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-owner-multiplepartner-process.v1.json")
        );

        clientSchemaManager.loadSchema(clientSchemaManager.toRegistryInfoList(schemas).get());
        return clientSchemaManager;
    }

    private RequestAccessControl.Builder prepareRequestAccessControlBuilder(ReadContext readContext) {
        String ownerId = null;
        String processNetworkId = null;
        Optional<String> ownerIdOptional = readContext.getOwnerId();
        if (ownerIdOptional.isPresent()) {
            ownerId = ownerIdOptional.get();
        }
        Optional<String> processNetworkIdOptional = readContext.getProcessNetworkId();
        if (processNetworkIdOptional.isPresent()) {
            processNetworkId = processNetworkIdOptional.get();
        }

        boolean isLinking = readContext.isLinking();
        Set<String> linkingOff = readContext.getLinkingOff();
        Set<String> requesterMembership = readContext.getRequesterMemberships();
        return RequestAccessControl.builder(ownerId, isLinking, linkingOff, false)
                .withAppMembershipNetworkNodeIds(requesterMembership)
                .withProcessNetworkInfo(processNetworkId, readContext.getProcessNetworkMemberships());
    }
}
