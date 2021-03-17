package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Sets;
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
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

public class MemcachedClientRxImplTest {

    @Rule
    public final TestName name = new TestName();

    private static BaseMemcachedClient baseMemcachedClient;
    private static MemcachedClientDelegate memcachedClientDelegate;
    private static ContextLogger contextLogger;
    private static final Vertx vertx = Vertx.vertx();
    private static WvAccessControls ownerWvAccessControlsMock;
    private static String appName = "MemcachedClientRxImplTest";
    private static String dataspace = "default";
    private static String appOwnerId = "owner1";
    private static EventHeaders eventHeaders = mock(EventHeaders.class);
    private static WorldviewMetricRegistry worldviewMetricRegistry =
            new WorldviewMetricRegistry(MemcachedClientRxImpl.class, appName);

    //class being tested
    private static MemcachedClientRxImpl memcachedClientRxBeingTested;

    @BeforeClass
    public static void before() throws Exception {
        Map<String, String> map = new HashMap<>();

        map.put("a","aa");
        map.put("b", "");

        var hydrated = map.entrySet().stream().filter(e -> e.getValue()!=null)
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));
        var unhydrated = map.entrySet().stream().filter(e -> e.getValue()==null)
                .collect(Collectors.toMap(e -> e.getKey(), e -> e.getValue()));

        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        //create the module context
        ModuleContext moduleContext = mock(ModuleContext.class);
        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);


        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.appName()).thenReturn(appName);
        when(eventHeaders.dataSpace()).thenReturn(dataspace);
        when(eventHeaders.ownerId()).thenReturn(appOwnerId);

        TLAuthzTokenClient tokenClient = WorldviewClientTestUtil.mockOwnerMemberships(appOwnerId, appName, null);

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

    @Test
    public void test_ownerHasAccess() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.appName()).thenReturn(appName);
        when(eventHeaders.dataSpace()).thenReturn(dataspace);
        when(eventHeaders.ownerId()).thenReturn(appOwnerId);

        String partnerId = "owner2";

        //app owner is owner1
        //app owner is allowed to access doc 00001 because doc is owned by owner1
        TLAuthzTokenClient tokenClient = WorldviewClientTestUtil.mockPartnerMemberships(appOwnerId, appName, partnerId,null);
        System.out.println("networkNodeId: " + tokenClient.getNetworkNodeId());
        System.out.println("membership network node ids:");
        tokenClient.getMembershipNetworkNodeId(appOwnerId, appName).stream().forEach(System.out::println);
        System.out.println("app mbrships:");
        tokenClient.getApplicationMemberships().stream().forEach(e -> System.out.println(e.applicationOwnerNetworkNodeId()));
        System.out.println("company mbrships:");
        tokenClient.getCompanyMemberships().stream().forEach(e -> System.out.println(e.name()));

        ownerWvAccessControlsMock = WvAccessControls.create(
                tokenClient,
                true,
                Sets.newHashSet(),
                contextLogger
        );

        var testDocs = mockMemcachedResults();

        testDocs = testDocs.entrySet().stream().filter(e -> e.getKey().equals("00001")).collect(Collectors.toMap(e -> e.getKey(), e->e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));

        DataLoader loader = mock(DataLoader.class);

        Single<Map<String, String>> result = memcachedClientRxBeingTested.getWithLoader(Set.of(), loader, contextLogger);

        result.test().assertNoErrors();
    }

    @Test
    public void test_nonOwner_NonPartner_AccessDenied() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        appOwnerId = "owner1";
        String partnerId = "owner2";
        //appOwnerId = "owner2";

        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.appName()).thenReturn(appName);
        when(eventHeaders.dataSpace()).thenReturn(dataspace);
        when(eventHeaders.ownerId()).thenReturn(appOwnerId);


        // app owner is owner1
        // doc owner is owner2
        // run as owner2 identity
        // token says owner2 is an appMember and doc 00002 is owned by owner2, however, appOwner owner1
        // doesn't own the document, so access should be denied
        TLAuthzTokenClient tokenClient = WorldviewClientTestUtil.mockPartnerMemberships(appOwnerId, appName, partnerId,null);

        ownerWvAccessControlsMock = WvAccessControls.create(
                tokenClient,
                true,
                Sets.newHashSet(),
                contextLogger
        );

        var testDocs = mockMemcachedResults();

        testDocs = testDocs.entrySet().stream().filter(e -> e.getKey().equals("00002")).collect(Collectors.toMap(e -> e.getKey(), e->e.getValue()));

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));

        DataLoader loader = mock(DataLoader.class);

        Single<Map<String, String>> result = memcachedClientRxBeingTested.getWithLoader(Set.of(), loader, contextLogger);

        result.test().assertError(t -> {
            return t instanceof AccessDeniedException
                    && t.getMessage().equals("User doesn't have permission to doc:00002");
        }).awaitTerminalEvent();
    }

    @Test
    public void test_nonOwner_IsPartner_AccessAllowed() throws Exception {
        System.out.println("***** " + name.getMethodName() + " *****");

        var testDocs = mockMemcachedResults();

        appOwnerId = "owner1";
        String partnerId = "owner2";

        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.appName()).thenReturn(appName);
        when(eventHeaders.dataSpace()).thenReturn(dataspace);
        when(eventHeaders.ownerId()).thenReturn(appOwnerId);

        // app owner is owner1
        // doc owner is owner1
        // run as owner2 identity
        // token says owner2 is an appMember, since doc says owner2 is partner, owner2 should have access
        TLAuthzTokenClient tokenClient = WorldviewClientTestUtil.mockPartnerMemberships(appOwnerId, appName, partnerId,null);

        // document 00003 owned by owner1 and identifies owner2 as a partner, so access should be granted
        testDocs = testDocs.entrySet().stream().filter(e -> e.getKey().equals("00003")).collect(Collectors.toMap(e -> e.getKey(), e->e.getValue()));

        ownerWvAccessControlsMock = WvAccessControls.create(
                tokenClient,
                true,
                Sets.newHashSet(),
                contextLogger
        );

        when(memcachedClientDelegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(testDocs));

        DataLoader loader = mock(DataLoader.class);

        Single<Map<String, String>> result = memcachedClientRxBeingTested.getWithLoader(Set.of(), loader, contextLogger);

        result.test().assertNoErrors().awaitTerminalEvent();
    }

    public Map<String, String> mockMemcachedResults() {
        // load a user object from a local json file
        String userDataStr1 = ResourceUtils.loadResource("/data/cache/dnp-user-00001-ac-owner1.json");
        String userDataStr2 = ResourceUtils.loadResource("/data/cache/dnp-user-00002-ac-owner2.json");
        String userDataStr3 = ResourceUtils.loadResource("/data/cache/dnp-user-00003-ac-owner1-partner2.json");

        List<String> dataPks = List.of("00001","00002","00003");

        Map userDataMap1 = Map.of("primaryKey", dataPks.get(0),
                                  "payload", userDataStr1);
        Map userDataMap2 = Map.of("primaryKey", dataPks.get(1),
                "payload", userDataStr2);
        Map userDataMap3 = Map.of("primaryKey", dataPks.get(2),
                "payload", userDataStr3);


        Map<String,String> mockResults =
                Map.of(dataPks.get(0), JsonObject.of(userDataMap1).toString(),
                       dataPks.get(1), JsonObject.of(userDataMap2).toString(),
                        dataPks.get(2), JsonObject.of(userDataMap3).toString());


        return mockResults;
    }


    public static SchemaValidator loadSchemaValidator() throws Exception {
        // initialize the schema validator
        SchemaValidator schemaValidator = new SchemaValidator(SchemaType.TLDB);

        // load the schemas for these tests
        var schemas = List.of(
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-owner-id-only.v1.json"),
                ResourceUtils.loadResource("/schemas/cache/wv.dnp-user-schema-partner-node-id.v1.json")
        );

        schemaValidator.loadSchema(schemaValidator.toRegistryInfoList(schemas).get());
        return schemaValidator;
    }
}
