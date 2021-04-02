package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Sets;
import com.sun.net.httpserver.HttpServer;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MemcachedClientRxImplTest {

    @Rule
    public final TestName name = new TestName();

    private static BaseMemcachedClient baseMemcachedClient;
    private static MemcachedClientDelegate memcachedClientDelegate;
    private static ContextLogger contextLogger;
    private static final Vertx vertx = Vertx.vertx();
    private static WvAccessControls ownerWvAccessControlsMock;
    private static final String defaultAppName = "MemcachedClientRxImplTest";
    private static final String defaultDataspace = "default";
    private static final String defaultOwnerId = "owner1";
    private static final String defaultContextualOwnerId = "contextualOwnerId";
    private static final String defaultPartnerNodeId = "partnerNodeId1";
    private static final String defaultProcessNetworkId = "processNetworkId1";

    private static EventHeaders eventHeaders = mock(EventHeaders.class);
    private static WorldviewMetricRegistry worldviewMetricRegistry =
            new WorldviewMetricRegistry(MemcachedClientRxImpl.class, defaultAppName);

    //class being tested
    private static MemcachedClientRxImpl memcachedClientRxBeingTested;

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImplTest.class.getSimpleName());
        System.out.println("*************************************************************");

        //create the module context
        ModuleContext moduleContext = mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(MemcachedClientRxImplTest.class, moduleContext);

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(defaultAppName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(defaultDataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(defaultOwnerId);
        Mockito.when(eventHeaders.contextualOwner()).thenReturn(defaultContextualOwnerId);

        ownerWvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null),
                true,
                Sets.newHashSet(),
                contextLogger
        );

        TLAuthzTokenClient tokenClient = WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, null);

        ownerWvAccessControlsMock = WvAccessControls.create(
                tokenClient,
                true,
                Sets.newHashSet(),
                contextLogger,
                false
        );

        MeterRegistry registry = mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        memcachedClientDelegate = mock(MemcachedClientDelegate.class);

        memcachedClientRxBeingTested = MemcachedClientRxImpl.getMemcacheClientRx(contextLogger,
                memcachedClientDelegate,
                DnpHeaderDataAdapter.from(eventHeaders),
                loadSchemaValidator(),
                ownerWvAccessControlsMock);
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
                .collect(Collectors.toMap(e -> e.getKey(), e->e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        DataLoader loader = mock(DataLoader.class);
        Single<Map<String, String>> result = memcachedClientRxBeingTested.getWithLoader(Set.of(), loader, contextLogger);
        result.test().assertNoErrors().assertResult(testDocs);
    }

    /*
     * I am partner2 using appX owned by owner1.
     * linking is on
     * I try to access document created by appX, owned by owner1.
     * Doc identifies partnerNetworkNodeId as partner2.
     * I am allowed access because I am partner2 and I am listed partner in the doc
     */
    @Test
    public void test_GetWithLoad_Partner_LinkingOn_AccessAllowed() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        //ownerId is owner1, partner2 is listed as partnerNetworkdNodeId in doc 00003
        WvAccessControls partner1WvAccessControl = WvAccessControls.create(
                WorldviewClientTestUtil.mockPartnerMemberships("owner1",
                        defaultAppName,
                        "partner2",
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
                .collect(Collectors.toMap(e -> e.getKey(), e->e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        DataLoader loader = mock(DataLoader.class);
        Single<Map<String, String>> result = memcachedClientRxToTest.getWithLoader(Set.of(), loader, contextLogger);
        result.test().assertNoErrors().assertResult(testDocs);
    }

    /*
     * I am not the owner of appX
     * I try to access document owned by owner1.
     * linking is off, so partnerships don't matter, access denied since I am not owner1
     */
    @Test
    public void test_GetWithLoad_NotOwner_LinkingOff_AccessDenied() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        //owner1 owns the doc, partner1 is listed as partner in the doc. We are neither so should be denied.
        WvAccessControls wvAccessControl = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships("notTheOwner",
                        defaultAppName,
                        defaultProcessNetworkId),
                false,
                Sets.newHashSet(),
                contextLogger);


        MemcachedClientRxImpl memcachedClientRxToTest = createMemcachedClient(defaultAppName, defaultDataspace,
                "notTheOwner", wvAccessControl, null);

        var testDocs = mockMemcachedResults()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().equals("00003"))
                .collect(Collectors.toMap(e -> e.getKey(), e->e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        DataLoader loader = mock(DataLoader.class);
        Single<Map<String, String>> result = memcachedClientRxToTest.getWithLoader(Set.of(), loader, contextLogger);
        result.test().assertError(t -> {
            return t instanceof AccessDeniedException
                    && t.getMessage().equals("User doesn't have permission to doc:00003");
        }).awaitTerminalEvent();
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
                .collect(Collectors.toMap(e -> e.getKey(), e->e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        DataLoader loader = mock(DataLoader.class);
        Single<Map<String, String>> result = memcachedClientRxToTest.getWithLoader(Set.of(), loader, contextLogger);
        result.test().assertError(t -> {
            return t instanceof AccessDeniedException
                    && t.getMessage().equals("User doesn't have permission to doc:00003");
        }).awaitTerminalEvent();
    }


    @Test
    public void test_GetWithLoad_ProcessNetwork_AccessDenied() throws Exception {

        //data for doc 00004 has processNetworkId = "processNetworkId1"
        // we should get access denied using processNetworkId2
        String processNetworkId = "processNetworkId2";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId),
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
                .collect(Collectors.toMap(e -> e.getKey(), e->e.getValue()));


        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        DataLoader loader = mock(DataLoader.class);
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), loader, contextLogger);

        result.test().assertError(t -> {
            return t instanceof AccessDeniedException
                    && t.getMessage().equals("User doesn't have permission to doc:00004");
        }).awaitTerminalEvent();
    }

    @Test
    public void test_GetWithLoad_ProcessNetwork_AccessAllowed() throws Exception {

        //data for doc 00004 has processNetworkId = "processNetworkId1"
        // we should get access allowed using processNetworkId1
        String processNetworkId = "processNetworkId1";

        WvAccessControls wvAccessControlsMock = WvAccessControls.create(
                WorldviewClientTestUtil.mockOwnerMemberships(defaultOwnerId, defaultAppName, processNetworkId),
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
                .collect(Collectors.toMap(e -> e.getKey(), e->e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));
        DataLoader loader = mock(DataLoader.class);
        Single<Map<String, String>> result = memcachedClientRx.getWithLoader(Set.of(), loader, contextLogger);

        result.test().assertNoErrors().awaitTerminalEvent();
    }

    public Map<String, String> mockMemcachedResults() {
        // load user objects from a local json file
        String userDataStr1 = ResourceUtils.loadResource("/data/cache/dnp-user-00001-ac-owner1.json");
        String userDataStr2 = ResourceUtils.loadResource("/data/cache/dnp-user-00002-ac-owner2.json");
        String userDataStr3 = ResourceUtils.loadResource("/data/cache/dnp-user-00003-ac-owner1-partner2.json");
        String userDataStr4 = ResourceUtils.loadResource("/data/cache/dnp-user-00004-ac-owner1-partner2-processnetwork1.json");

        List<String> dataPks = List.of("00001","00002","00003","00004");

        Map userDataMap1 = Map.of("primaryKey", dataPks.get(0), "payload", userDataStr1);
        Map userDataMap2 = Map.of("primaryKey", dataPks.get(1), "payload", userDataStr2);
        Map userDataMap3 = Map.of("primaryKey", dataPks.get(2), "payload", userDataStr3);
        Map userDataMap4 = Map.of("primaryKey", dataPks.get(3), "payload", userDataStr4);

        Map<String,String> mockResults =
                Map.of(dataPks.get(0), JsonObject.of(userDataMap1).toString(),
                       dataPks.get(1), JsonObject.of(userDataMap2).toString(),
                        dataPks.get(2), JsonObject.of(userDataMap3).toString(),
                        dataPks.get(3), JsonObject.of(userDataMap4).toString());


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

        MeterRegistry registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        // init metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(MemcachedClientRxImpl.class, appName);

        MemcachedClientRxImpl memcachedClientRxToTest = MemcachedClientRxImpl.getMemcacheClientRx(contextLogger,
                memcachedClientDelegate,
                DnpHeaderDataAdapter.from(eventHeaders),
                loadSchemaValidator(),
                wvAccessControls);

        return memcachedClientRxToTest;
    }

    public static SchemaValidator loadSchemaValidator() throws Exception {
        // initialize the schema validator
        SchemaValidator schemaValidator = new SchemaValidator(SchemaType.TLDB);

        // load the schemas for these tests
        var schemas = List.of(
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-owner.v1.json"),
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-owner-partner.v1.json"),
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-owner-partner-process.v1.json")
        );

        schemaValidator.loadSchema(schemaValidator.toRegistryInfoList(schemas).get());
        return schemaValidator;
    }
}
