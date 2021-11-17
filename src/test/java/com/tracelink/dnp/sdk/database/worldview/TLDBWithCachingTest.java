package com.tracelink.dnp.sdk.database.worldview;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Filters;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.SortField;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapterImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WvCacheConfig;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.result.WriteResult;
import com.tracelink.wv.common.model.context.WriteContext;
import com.tracelink.wv.common.model.query.QueryBuilder;
import com.tracelink.wv.common.util.Guid;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections.CollectionUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET_HIT;
import static com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET_MISS;
import static com.tracelink.dnp.sdk.utils.TLDBUtils.insertSchemas;
import static com.tracelink.dnp.sdk.utils.TLDBUtils.newTLDatabaseRx;
import static java.lang.Boolean.FALSE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Matchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/*
 * Class was created as a testing utility, for running against a real memcached instance and tldb instance running
 * locally. Not all tldbDelegator methods exercised. Additional calls can be added as needed.
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({BackendRegistries.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@Ignore
public class TLDBWithCachingTest implements QueryBuilder {

    private static final String DATASPACE = "EndToEndTest";
    private static final String APP = "wv";
    private static final String ENV = "local";
    private static final String DB_NAME_1 = "wv-endToEndTest-db-1";

    private final Vertx vertx = Vertx.vertx();
    private final ModuleContext moduleContext = ModuleContext.builder().build();
    private final ContextLogger logger = UnitTestUtils.createUnitTestLogger(TLDBWithCachingTest.class);
    {
        logger.addContextParam("TestParam", "TestParamVal");
    }

    private TLDatabaseRx tlDatabaseRx1;
    private TLDBDelegator tldbDelegator;
    private TLDBCacheMetricRegistry metricRegistry;
    private MemcachedClientRxImpl memcachedClientRx;
    private final String DNP_USER = ResourceUtils.loadResource("/data/tldb/dnp-user.json");

    @Before
    public void before() throws Exception {
        //TestUtils.setupThreading();

        //database1 = newTLDatabaseRx("endToEndTest", DB_NAME_1);
        tlDatabaseRx1 = newTLDatabaseRx("localhost", "9000", "endToEndTest", DB_NAME_1);
        loadSchemasToDatabase(tlDatabaseRx1);


        WVCacheConfigurationSettings wvCacheConfigurationSettings =
                WVCacheConfigurationSettings.ofWVDataStore(WVCacheConfigurationSettings.WVDataStoreType.MEMCACHED)
                        .setAppName(APP)
                        .setEnvName(ENV)
                        .setDataspace(DATASPACE)
                        .build();

        memcachedClientRx = buildMemcachedClient(wvCacheConfigurationSettings);

        //BackendRegistries.getDefaultNow() is called by TLDBCacheMetricRegistry
        //during construction. Need to ensure it returns a valid MeterRegistry or
        //else a NoopMeterRegistry is returned - and metrics wont be collected.
        PowerMockito.mockStatic(BackendRegistries.class);
        SimpleMeterRegistry simpleMeterRegistry = new SimpleMeterRegistry();
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(simpleMeterRegistry);

        //make sure the MeterRegistry inside DefaultMetricRegistry instance is reset before each test.
        //otherwise, counts will be cumulative for all tests.
        Whitebox.setInternalState(DefaultMetricRegistry.instance(moduleContext), "registry", simpleMeterRegistry);

        //now create the metricRegistry
        metricRegistry = new TLDBCacheMetricRegistry(TLDBClientRxCacheAdapterImpl.class, moduleContext);
        System.out.println("Creating new metric registry " + metricRegistry);

        //the tldb cache config...
        WvCacheConfig wvCacheConfig =
                WvCacheConfig.builder().withEnableTLDBDataCache(true)
                                   .withEnableTLDBQueryCache(true)
                                   .withCacheTestMode(true)
                                   .withTldbDataCacheTTL(300)
                                   .build();

        //and then the cache adapter
        System.out.println("Creating new cache adapter ");

        TLDBClientRxCacheAdapter cacheAdapter = new TLDBClientRxCacheAdapterImpl.Builder().withWvCachingEnabled(true)
                                                                                    .withWvCacheConfig(wvCacheConfig)
                                                                                    .withLogger(logger)
                                                                                    .withMemcachedClient(memcachedClientRx)
                                                                                    .withMetricRegistry(metricRegistry)
                                                                                    .withCacheInvalidator(CacheInvalidator.newInstance(logger)).build();
        System.out.println("Creating new cache adapter " + cacheAdapter);

        //and finally the delegator
        tldbDelegator = buildTLDBDelegator(tlDatabaseRx1, cacheAdapter);
        System.out.println("Created new tldbDelegator " + tldbDelegator);
    }

    /*
     * Constructs the TLDBDelegator that will be the subject of the test calls.
     */
    private TLDBDelegator buildTLDBDelegator(TLDatabaseRx tlDatabaseRx, TLDBClientRxCacheAdapter cacheAdapter) {

        TLDBDelegator.Builder builder = new TLDBDelegator.Builder();
        TLDBDelegator tldbDelegator = builder.withAppName(APP)
                .withContextLogger(logger)
                .withDbName(DB_NAME_1)
                .withDataspace(DATASPACE)
                .withVertx(vertx)
                .withCacheAdapter(cacheAdapter)
                .withModuleContext(ModuleContext.builder().build())
                .build();
        Whitebox.setInternalState(tldbDelegator, "internalDatabase", tlDatabaseRx);

        return tldbDelegator;
    }

    /*
     * constructs the MemcachedClient that will be used by the TLDBDelegator
     */
    private MemcachedClientRxImpl buildMemcachedClient(WVCacheConfigurationSettings cacheSettings) throws Exception {
        MemcachedClientDelegate memcachedClientDelegate
                = MemcachedClientDelegate.builder()
                .withVertx(vertx)
                .withWvCacheConfigurationSettings(cacheSettings)
                .withMetricClient(DefaultMetricRegistry.instance(moduleContext))
                .build();

        DnpHeaderData dnpHeaderData = mock(DnpHeaderData.class);
        when(dnpHeaderData.getAppName()).thenReturn(APP);
        SchemaValidator schemaValidator = mock(SchemaValidator.class);
        WvAccessControls wvAccessControls = mock(WvAccessControls.class);

        when(wvAccessControls.isAccessControlsDisabled()).thenReturn(true);
        when(wvAccessControls.hasAccess(anyString(),any(Map.class),
                any(DnpHeaderData.class),
                any(Boolean.class),
                any(SchemaValidator.class))).thenReturn(true);

        MemcachedClientRxImpl memcachedClientRx = MemcachedClientRxImpl.getMemcacheClientRx(
                logger,
                ModuleContext.builder().build(),
                memcachedClientDelegate,
                dnpHeaderData,
                schemaValidator,
                wvAccessControls);


        Whitebox.setInternalState(memcachedClientRx, "memcachedClientDelegate", memcachedClientDelegate);

        return memcachedClientRx;
    }

    /*
     * loads the test schemas into the supplied database.
     */
    private static TLDatabaseRx loadSchemasToDatabase(TLDatabaseRx databaseRx) {
        List<String> schemaPaths = new ArrayList<>();
        schemaPaths.add("/schemas/opus/new/wv.dnp-user-schema.v1.json");
        schemaPaths.add("/schemas/opus/new/wv.dnp-user-schema.v2.json");
        schemaPaths.add("/schemas/opus/new/wv.dnp-user-schema.v3.json");
        schemaPaths.add("/schemas/opus/customField/wv.dnp-user-schema-base.v1.json");
        schemaPaths.add("/schemas/opus/customField/wv.dnp-user-schema-ext.v1.json");
        schemaPaths.add("/schemas/opus/customField/wv.dnp-user-schema-ext-ext.v1.json");
        schemaPaths.add("/schemas/cache/wv.dnp-user-schema-owner.v1.json");
        schemaPaths.add("/schemas/cache/system.tldbQueryScope.v1.json");
//        schemaPaths.add("/schemas/opus/new/tlqe-tldbtestapp.tldbHike.v2.json");
        insertSchemas(databaseRx, schemaPaths);
        return databaseRx;
    }

    class DnpUserContent {
        String name;
        String college;

        public DnpUserContent() {}

        public DnpUserContent(String name, String college) {
            this.name = name;
            this.college = college;
        }
    }

    @Test
    public void writeOneTest() {
        writeDnpUserRecords(tlDatabaseRx1, 15, null);
    }

    @Test
    public void testLuceneQuery_DataCache() {
//        for(int i=19; i>0; i--) {
//            DnpUserContent userContent = new DnpUserContent("frank-" + String.valueOf(i), "umass");
//            writeDnpUserRecords(tlDatabaseRx1, 1, userContent);
//        }
        ReadContext readContext = mock(ReadContext.class);

        TLDBDelegator.ReadContextPack pack = new TLDBDelegator.ReadContextPack();
        pack.setContextLogger(logger)
                .setLinking(false)
                .setLinkingOff(new HashSet<>())
                .setOwnerId("pfizer")
                .setRequesterMemberships(new HashSet<>())
                .setReadContext(readContext);

        String schemaId = "wv:dnp-user-schema";
        String condition = "index-fts-username:frank";

        LinkedHashMap sortFields = new LinkedHashMap();
        SortField.SortFieldOrder sortDirection = SortField.SortFieldOrder.DESCENDING;
        sortFields.put("index-fts-username", sortDirection);

        Term term = Filters.fts(schemaId, condition, new SortField(sortFields), 0);
        Query queryLuceneFts = Filters.query(term);

        String pagingInfo = null;
        List<String> names = new ArrayList<>();
        do {
            queryLuceneFts.setPagingInfo(pagingInfo);

            Single<ReadResult> readResult = tldbDelegator.query(queryLuceneFts, pack.setReadContext(readContext));
            ReadResult queryResult = readResult.blockingGet();
            for(com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry entry: queryResult.documents()) {
                WorldviewReadResultEntryImpl wventry = (WorldviewReadResultEntryImpl) entry;
                String jsonDoc = wventry.payload().get();
                JsonObject jsonObject = JsonObject.fromJson(jsonDoc).get();
                String name = jsonObject.at("data.username", String.class);
                names.add(name);
                System.out.println(name);
            }
            pagingInfo = queryResult.pagingInfo();
            System.out.println("paging info: " + pagingInfo);
        } while (pagingInfo != null);

        boolean isSortedCorrectly = isSorted(names, sortDirection == SortField.SortFieldOrder.DESCENDING);

        if (! isSortedCorrectly) {
            System.out.println("*** Names are NOT sorted correctly! ***");
        } else {
            System.out.println("*** Names ARE sorted correctly! ***");
        }
        Assert.assertTrue("Sort order is wrong", isSortedCorrectly);
    }

    public static boolean isSorted(List<String> listOfStrings, boolean isDescending) {
        if (listOfStrings.isEmpty() || listOfStrings.size() == 1) {
            return true;
        }

        String previous = listOfStrings.get(0);
        for(String current: listOfStrings) {
            if (isDescending) {
                if (current.compareTo(previous) > 0) {
                    return false;
                }
            } else {
                if (current.compareTo(previous) < 0) {
                    return false;
                }
            }
            previous = current;
        }
        return true;
    }

    @Test
    public void testQueryOne_DataCache() {
        System.out.println("Running testQueryOne");

        ReadContext readContext = mock(ReadContext.class);

        TLDBDelegator.ReadContextPack pack = new TLDBDelegator.ReadContextPack();
        pack.setContextLogger(logger)
                .setLinking(false)
                .setLinkingOff(new HashSet<>())
                .setOwnerId("pfizer")
                .setRequesterMemberships(new HashSet<>())
                .setReadContext(readContext);
        String schemaId = "wv:dnp-user-schema";

        String pagingInfo = null;
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "NAME_PLACEHOLDER"));
        query.setMaximumResults(6);

        do {
            query.setPagingInfo(pagingInfo);

            Single<ReadResult> readResult = tldbDelegator.query(query, pack.setReadContext(readContext));
            ReadResult queryResult = readResult.blockingGet();
            for(com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry entry: queryResult.documents()) {
                WorldviewReadResultEntryImpl wventry = (WorldviewReadResultEntryImpl) entry;
                System.out.println(wventry);
                System.out.println(wventry.payload());
            }
            pagingInfo = queryResult.pagingInfo();
            System.out.println("paging info: " + pagingInfo);
        } while (pagingInfo != null);

    }

    @Test
    public void saveOne() {
        String DNP_USER_TO_INVALIDATE = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate.json");
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext =
                com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> saveOneSingle = tldbDelegator.saveOne(DNP_USER_TO_INVALIDATE, contextPack);

        com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult batch = saveOneSingle.blockingGet();
    }

    @Test
    public void test_QueryCache() {
        System.out.println("Running testQueryOne");

        ReadContext readContext = mock(ReadContext.class);

        TLDBDelegator.ReadContextPack pack = new TLDBDelegator.ReadContextPack();
        pack.setContextLogger(logger)
            .setLinking(false)
            .setLinkingOff(new HashSet<>())
            .setOwnerId("pfizer")
            .setRequesterMemberships(new HashSet<>())
            .setReadContext(readContext);

        String schemaId = "wv:dnp-user-schema";

        String pagingInfo = null;
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);
        do {
            query.setPagingInfo(pagingInfo);

            Single<ReadResult> readResult = tldbDelegator.query(query, pack.setReadContext(readContext));
            ReadResult queryResult = readResult.blockingGet();
            for(com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry entry: queryResult.documents()) {
                WorldviewReadResultEntryImpl wventry = (WorldviewReadResultEntryImpl) entry;
                System.out.println(wventry.payload().get());
            }
            pagingInfo = queryResult.pagingInfo();
        } while (pagingInfo != null);

    }

    public void testConcurrency() throws InterruptedException {
        System.out.println("Running testConcurrency");
        String hike = ResourceUtils.loadResource("data/cache/tldbHike.json");

        JsonObject userJsonObject = JsonObject.fromJson(hike).get();

        int numThreads = 1;
        int numIterations = 1;

        Integer startingAge = userJsonObject.getInteger("qeDoubleAttribute");
        System.out.println("starting age " + startingAge);
        Queue<String> readCallResults = new ConcurrentLinkedQueue<String>();

        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        String NULL_RESULT_MARKER = "*** NULL  document returned ***";

        for(int i=0; i<numThreads; i++){
            executor.execute(() -> {
                for(int j=0; j<numIterations; j++) {
                    String pk;
                    ReadResultEntry rre = readRecord("tlqe-tldbtestapp:tldbHike#c11");

                    if (rre == null) {
                        readCallResults.add("*** NULL  document returned ***");
                        System.out.println(Thread.currentThread().getName() + " *** NULL  document returned ***");
                    } else {
                        JsonObject userObj = JsonObject.fromJson(rre.payload().get()).get();
                        Integer age = userObj.at("data.qeDoubleAttribute", Integer.class);
                        readCallResults.add(Thread.currentThread().getName() + " got " + age.toString());
                        System.out.println(Thread.currentThread().getName() + " read dblAttrib " + age);
                        Integer newAge = Integer.valueOf(age.intValue()+1);
                        userObj.getJsonObject("data").put("qeDoubleAttribute", newAge);
                        pk = userObj.getString("primaryKey");
                        try {
                            pk = updateRecord(userObj.toString());
                        } catch (OptimisticLockingException e) {
                            System.out.println("*** caught ole ***");
                            System.out.println(userObj.toString());
                            System.out.println("*** end payload ***");
                            rre = readRecord("tlqe-tldbtestapp:tldbHike#c11");
                            try {
                                userObj = JsonObject.fromJson(rre.payload().get()).get();
                                pk = updateRecord(userObj.toString());
                                System.out.println("*** successful on 2nd attempt ***");
                                System.out.println(userObj.toString());
                                System.out.println("*** end payload 2nd attempt ***");
                            } catch (OptimisticLockingException e2) {
                                System.out.println("*** caught ole on 2nd attempt ***");
                                System.out.println(userObj.toString());
                                System.out.println("*** end payload 2nd attempt ***");
                            }
                        }
                        readCallResults.add(Thread.currentThread().getName() + " SET " + newAge);
                        System.out.println(Thread.currentThread().getName() + " updated pk " + pk);
                    }
                }
            });
        }
        executor.shutdown();
        executor.awaitTermination(2, TimeUnit.MINUTES);

        System.out.println("*** Collection of read responses ***");
        readCallResults.stream().forEachOrdered(System.out::println);

        long readCounts = readCallResults.stream().filter(s -> s.contains(" got ")).count();
        Assert.assertEquals(numThreads * numIterations, readCounts);

        System.out.println(String.format("expected %d read responses, got %d", numThreads*numIterations, readCounts));

        Assert.assertFalse(readCallResults.stream().anyMatch(s -> s.equals(NULL_RESULT_MARKER)));
    }

    @Test
    public void testConcurrentReadsAndWrites() throws InterruptedException {
        System.out.println("Running testConcurrentReadsAndWrites");
        String user = ResourceUtils.loadResource("data/cache/dnp-user-00001-ac-owner1.json");

        JsonObject userJsonObject = JsonObject.fromJson(user).get();

        int numThreads = 6;
        int numIterations = 3;

        Integer startingAge = userJsonObject.getInteger("age");
        System.out.println("starting age " + startingAge);
        Queue<String> readCallResults = new ConcurrentLinkedQueue<String>();

        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        String NULL_RESULT_MARKER = "*** NULL  document returned ***";

        for(int i=0; i<numThreads; i++){
            executor.execute(() -> {
                for(int j=0; j<numIterations; j++) {
                    String pk;
                    ReadResultEntry rre = readRecord("wv:dnp-user-schema#00001");

                    if (rre == null) {
                        readCallResults.add("*** NULL  document returned ***");
                        System.out.println(Thread.currentThread().getName() + " *** NULL  document returned ***");
                    } else {
                        JsonObject userObj = JsonObject.fromJson(rre.payload().get()).get();
                        Integer age = userObj.at("data.age", Integer.class);
                        readCallResults.add(Thread.currentThread().getName() + " got " + age.toString());
                        System.out.println(Thread.currentThread().getName() + " read age " + age);
                        Integer newAge = Integer.valueOf(age.intValue()+1);
                        userObj.getJsonObject("data").put("age", newAge);
                        pk = userObj.getString("primaryKey");
                        try {
                            pk = updateRecord(userObj.toString());
                        } catch (OptimisticLockingException e) {
                            System.out.println("*** caught ole ***");
                            System.out.println(userObj.toString());
                            System.out.println("*** end payload ***");
                            rre = readRecord("wv:dnp-user-schema#00001");
                            try {
                                userObj = JsonObject.fromJson(rre.payload().get()).get();
                                pk = updateRecord(userObj.toString());
                                System.out.println("*** successful on 2nd attempt ***");
                                System.out.println(userObj.toString());
                                System.out.println("*** end payload 2nd attempt ***");
                            } catch (OptimisticLockingException e2) {
                                System.out.println("*** caught ole on 2nd attempt ***");
                                System.out.println(userObj.toString());
                                System.out.println("*** end payload 2nd attempt ***");
                            }
                        }
                        readCallResults.add(Thread.currentThread().getName() + " SET " + newAge);
                        System.out.println(Thread.currentThread().getName() + " updated pk " + pk);
                    }
                }
            });
        }
        executor.shutdown();
        executor.awaitTermination(2, TimeUnit.MINUTES);

        System.out.println("*** Collection of read responses ***");
        readCallResults.stream().forEachOrdered(System.out::println);

        long readCounts = readCallResults.stream().filter(s -> s.contains(" got ")).count();
        Assert.assertEquals(numThreads * numIterations, readCounts);

        System.out.println(String.format("expected %d read responses, got %d", numThreads*numIterations, readCounts));

        Assert.assertFalse(readCallResults.stream().anyMatch(s -> s.equals(NULL_RESULT_MARKER)));
    }

    @Test
    public void testReadAndThenWrite() throws InterruptedException, OptimisticLockingException {
        System.out.println("Running testConcurrentReadsAndWrites");
        String user = ResourceUtils.loadResource("data/cache/dnp-user-readthencreate.json");
        String id = UUID.randomUUID().toString();
        user = user.replace("RANDOMUUID", id);

        String pk = "wv:dnp-user-schema#" + id;

        JsonObject userJsonObject = JsonObject.fromJson(user).get();

        ReadResultEntry rre = readRecord(pk);
        if (rre == null) {
            createRecord(userJsonObject.toString());
        }

        rre = readRecord(pk);
        System.out.println(rre.primaryKey().get());
    }

    private String createRecord(String user) throws OptimisticLockingException {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext =
                com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext.builder().setSkipVerChk(FALSE).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);


        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult
                = tldbDelegator.insertOne(user, contextPack);

        com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult out[]
                = new com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult[] {null};
        Throwable err[] = new Throwable[] {null};

        writeResult.doOnSuccess(response -> {
            out[0] = response;
        }).doOnError(throwable -> {
            err[0] = throwable;
            throwable.printStackTrace();
            System.out.println(err[0].getClass().getSimpleName());
        }).test().awaitCount(1);

        if (err[0] != null && err[0] instanceof OptimisticLockingException) {
            throw (OptimisticLockingException)err[0];
        }

        return out[0].documents().get(0).primaryKey();
    }

    private String updateRecord(String user) throws OptimisticLockingException {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext =
                com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext.builder().setSkipVerChk(FALSE).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);


        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult
                    = tldbDelegator.saveOne(user, contextPack);

        com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult out[]
                = new com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult[] {null};
        Throwable err[] = new Throwable[] {null};

        writeResult.doOnSuccess(response -> {
            out[0] = response;
        }).doOnError(throwable -> {
            err[0] = throwable;
            throwable.printStackTrace();
            System.out.println(err[0].getClass().getSimpleName());
        }).test().awaitCount(1);

        if (err[0] != null && err[0] instanceof OptimisticLockingException) {
            throw (OptimisticLockingException)err[0];
        }

        return out[0].documents().get(0).primaryKey();
    }

    private ReadResultEntry readRecord(String pk) {
        //read record from TLDB
        ReadContext readContext = mock(ReadContext.class);
        TLDBDelegator.ReadContextPack pack = new TLDBDelegator.ReadContextPack();
        pack.setContextLogger(logger)
                .setLinking(false)
                .setLinkingOff(new HashSet<>())
                .setOwnerId("pfizer")
                .setRequesterMemberships(new HashSet<>())
                .setReadContext(readContext);

        Single<ReadResult> singleReadResult = tldbDelegator.getOne(pk,
                pack.setReadContext(readContext));
        ReadResult readResult = singleReadResult.blockingGet();
        if (readResult.documents().size()==0) {
            return null;
        }
        return readResult.documents().get(0);
    }

    @Test
    public void testGetOne_usingLoader() throws JsonProcessingException {
        System.out.println("Running testGetOne_usingLoader");
        //write one record to tldb
        List<String> pks = writeDnpUserRecords(tlDatabaseRx1, 1, null);

        //read record from TLDB
        ReadContext readContext = mock(ReadContext.class);

        TLDBDelegator.ReadContextPack pack = new TLDBDelegator.ReadContextPack();
        pack.setContextLogger(logger)
                .setLinking(false)
                .setLinkingOff(new HashSet<>())
                .setOwnerId("pfizer")
                .setRequesterMemberships(new HashSet<>())
                .setReadContext(readContext);


        System.out.println("** find object that's in the db but not yet in cache **");

        //find an object that IS in the DB, first read won't find in cache and will have to read from DB
        Single<ReadResult> singleReadResult = tldbDelegator.getOne(pks.get(0), pack.setReadContext(readContext));
        singleReadResult
                .doOnError(t -> t.printStackTrace())
                .doOnSuccess(rr -> {
                    List<String> returnedKeys =
                            rr.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
                    //ensure size of returned key list is same as size of requested
                    assertEquals(pks.size(), returnedKeys.size());
                    //ensure no keys in 1 list that are not in the other
                    assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
                    assertTrue(CollectionUtils.subtract(pks, returnedKeys).isEmpty());
                })
                .test()
                .assertNoErrors()
                .awaitDone(100, TimeUnit.SECONDS);;

        System.out.println("** find object that's now in the cache **");

        //second reads SHOULD get cache hit
        Single<ReadResult> singleReadResult2 = tldbDelegator.getOne(pks.get(0), pack.setReadContext(readContext));
        singleReadResult2
                .doOnSuccess(rr -> {
                    List<String> returnedKeys2 =
                            rr.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
                    //ensure size of returned key list is same as size of requested
                    assertEquals(pks.size(), returnedKeys2.size());
                    //ensure no keys in 1 list that are not in the other
                    assertTrue(CollectionUtils.subtract(returnedKeys2, pks).isEmpty());
                    assertTrue(CollectionUtils.subtract(pks, returnedKeys2).isEmpty());
                })
                .test()
                .assertNoErrors()
                .awaitDone(100, TimeUnit.SECONDS);;

        System.out.println("** find object that's now in the cache (again) **");

        Single<ReadResult> singleReadResult3 = tldbDelegator.getOne(pks.get(0), pack.setReadContext(readContext));
        singleReadResult3
                .doOnError(t -> t.printStackTrace())
                .doOnSuccess(rr -> {
                    List<String> returnedKeys3 =
                            rr.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
                    //ensure size of returned key list is same as size of requested
                    assertEquals(pks.size(), returnedKeys3.size());
                    //ensure no keys in 1 list that are not in the other
                    assertTrue(CollectionUtils.subtract(returnedKeys3, pks).isEmpty());
                    assertTrue(CollectionUtils.subtract(pks, returnedKeys3).isEmpty());
                })
                .test()
                .assertNoErrors()
                .awaitDone(100, TimeUnit.SECONDS);;

    }

    @Test
    public void testGetMany_usingLoader() throws JsonProcessingException {
        System.out.println("Running testGetMany_usingCache");
        //write one record to tldb
        List<String> pks = writeDnpUserRecords(tlDatabaseRx1, 100, null);

        //read record from TLDB
        ReadContext readContext = mock(ReadContext.class);

        TLDBDelegator.ReadContextPack pack = new TLDBDelegator.ReadContextPack();
        pack.setContextLogger(logger)
                .setLinking(false)
                .setLinkingOff(new HashSet<>())
                .setOwnerId("pfizer")
                .setRequesterMemberships(new HashSet<>())
                .setReadContext(readContext);

        System.out.println("** find objects that's in DB but not in cache **");

        Single<ReadResult> singleReadResult = tldbDelegator.getMany(pks, pack.setReadContext(readContext));
        singleReadResult
                .doOnError(t -> t.printStackTrace())
                .doOnSuccess(rr -> {
                    //when at least 1 record comes from the database then a trip to db was made, so dbTxId should be >0
                    Assert.assertTrue(0L < ((WorldviewReadResultImpl)rr).getDbTxId());
                    List<String> returnedKeys =
                            rr.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
                    //ensure size of returned key list is same as size of requested
                    assertEquals(pks.size(), returnedKeys.size());
                    //ensure no keys in 1 list that are not in the other
                    assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
                    assertTrue(CollectionUtils.subtract(pks, returnedKeys).isEmpty());
                })
                .test()
                .assertNoErrors()
                .awaitDone(1000, TimeUnit.SECONDS);;

        System.out.println("** find objects now in cache **");

        Single<ReadResult> singleReadResult2 = tldbDelegator.getMany(pks, pack.setReadContext(readContext));
        singleReadResult2
                .doOnSuccess(rr -> {
                    //when all reads come from the cache then no trip to db was made, so dbTxId should be 0
                    Assert.assertEquals(0L, ((WorldviewReadResultImpl)rr).getDbTxId());
                    List<String> returnedKeys2 =
                            rr.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
                    //ensure size of returned key list is same as size of requested
                    assertEquals(pks.size(), returnedKeys2.size());
                    //ensure no keys in 1 list that are not in the other
                    assertTrue(CollectionUtils.subtract(returnedKeys2, pks).isEmpty());
                    assertTrue(CollectionUtils.subtract(pks, returnedKeys2).isEmpty());
                })
                .test()
                .assertNoErrors()
                .awaitDone(1000, TimeUnit.SECONDS);;

        System.out.println("** find objects now in cache (again)**");

        Single<ReadResult> singleReadResult3 = tldbDelegator.getMany(pks, pack.setReadContext(readContext));
        singleReadResult3
                .doOnError(t -> t.printStackTrace())
                .doOnSuccess(rr -> {
                    List<String> returnedKeys3 =
                            rr.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
                    //ensure size of returned key list is same as size of requested
                    assertEquals(pks.size(), returnedKeys3.size());
                    //ensure no keys in 1 list that are not in the other
                    assertTrue(CollectionUtils.subtract(returnedKeys3, pks).isEmpty());
                    assertTrue(CollectionUtils.subtract(pks, returnedKeys3).isEmpty());
                })
                .test()
                .assertNoErrors()
                .awaitDone(100, TimeUnit.SECONDS);;

    }

    @Test
    public void testGetOne_usingCache_exclusionList() throws JsonProcessingException {
        System.out.println("Running testGetOne_usingCache_exclusionList");

        WvCacheConfig wvCacheConfig =
                WvCacheConfig.builder().withEnableTLDBDataCache(true)
                        .withEnableTLDBQueryCache(true)
                        .withCacheTestMode(true)
                        .withTldbDataCacheTTL(300)
                        .withExcludedSchemaIds(List.of("wv:dnp-user-schema"))
                        .build();

        //and then the cache adapter
        System.out.println("Creating new cache adapter ");

        TLDBClientRxCacheAdapter cacheAdapter = new TLDBClientRxCacheAdapterImpl.Builder().withWvCachingEnabled(true)
                .withWvCacheConfig(wvCacheConfig)
                .withLogger(logger)
                .withMemcachedClient(memcachedClientRx)
                .withMetricRegistry(metricRegistry)
                .withCacheInvalidator(CacheInvalidator.newInstance(logger)).build();
        System.out.println("Creating new cache adapter " + cacheAdapter);

        //and finally the delegator
        var tldbDelegator = buildTLDBDelegator(tlDatabaseRx1, cacheAdapter);
        System.out.println("Created new tldbDelegator " + tldbDelegator);

        //write one record to tldb
        List<String> pks = writeDnpUserRecords(tlDatabaseRx1, 1, null);

        //read record from TLDB
        ReadContext readContext = mock(ReadContext.class);

        TLDBDelegator.ReadContextPack pack = new TLDBDelegator.ReadContextPack();
        pack.setContextLogger(logger)
                .setLinking(false)
                .setLinkingOff(new HashSet<>())
                .setOwnerId("pfizer")
                .setRequesterMemberships(new HashSet<>())
                .setReadContext(readContext);

        //find an object that IS in the DB, first read won't find in cache and will have to read from DB
        Single<ReadResult> singleReadResult = tldbDelegator.getOne(pks.get(0), pack.setReadContext(readContext));
        ReadResult readResult = singleReadResult.blockingGet();
        var returnedKeys =
                readResult.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());

        //ensure size of returned key list is same as size of requested
        assertEquals(pks.size(), returnedKeys.size());
        //ensure no keys in 1 list that are not in the other
        assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
        assertTrue(CollectionUtils.subtract(pks, returnedKeys).isEmpty());

        //second reads should also get it directly from the DB, since this object is in the exclusion list
        Single<ReadResult> singleReadResult2 = tldbDelegator.getOne(pks.get(0), pack.setReadContext(readContext));
        ReadResult readResult2 = singleReadResult2.blockingGet();
        returnedKeys =
                readResult2.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
        var lastUpdatedTimeStamp = JsonObject.fromJson(readResult.documents().get(0).payload().get()).get().getLong("lastUpdatedDateTime");
        // when returned from DB the timestamp starts with '1', as supposed to starts with '2' when returned from cache
        assertTrue(lastUpdatedTimeStamp.toString().startsWith("1"));

        //ensure size of returned key list is same as size of requested
        assertEquals(pks.size(), returnedKeys.size());
        //ensure no keys in 1 list that are not in the other
        assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
        assertTrue(CollectionUtils.subtract(pks, returnedKeys).isEmpty());

    }

    @Test
    public void testGetOne_usingCache() throws JsonProcessingException {
        System.out.println("Running testGetOne_usingCache");
        //write one record to tldb
        List<String> pks = writeDnpUserRecords(tlDatabaseRx1, 1, null);

        //read record from TLDB
        ReadContext readContext = mock(ReadContext.class);

        TLDBDelegator.ReadContextPack pack = new TLDBDelegator.ReadContextPack();
        pack.setContextLogger(logger)
                .setLinking(false)
                .setLinkingOff(new HashSet<>())
                .setOwnerId("pfizer")
                .setRequesterMemberships(new HashSet<>())
                .setReadContext(readContext);

        String nonexists = pks.get(0).replace("1","2");
        Single<ReadResult> singleReadResult0 = tldbDelegator.getOne(nonexists, pack.setReadContext(readContext));
        ReadResult readResult0  = singleReadResult0.blockingGet();
        List<String> returnedKeys =
                readResult0.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
//        assertEquals(Double.valueOf(0),getNumHits());
//        assertEquals(Double.valueOf(1),getNumMisses());

        //ensure size of returned key list is same as size of requested
        assertEquals(0, returnedKeys.size());
        //ensure keys in each list are what we expect
        assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
        assertTrue(CollectionUtils.subtract(pks, returnedKeys).size()==1);


        //find an object that IS in the DB, first read won't find in cache and will have to read from DB
        Single<ReadResult> singleReadResult = tldbDelegator.getOne(pks.get(0), pack.setReadContext(readContext));
        ReadResult readResult = singleReadResult.blockingGet();
        returnedKeys =
                readResult.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
//        assertEquals(Double.valueOf(0),getNumHits());
//        assertEquals(Double.valueOf(2),getNumMisses());

        //ensure size of returned key list is same as size of requested
        assertEquals(pks.size(), returnedKeys.size());
        //ensure no keys in 1 list that are not in the other
        assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
        assertTrue(CollectionUtils.subtract(pks, returnedKeys).isEmpty());

        //second reads SHOULD get cache hit
        Single<ReadResult> singleReadResult2 = tldbDelegator.getOne(pks.get(0), pack.setReadContext(readContext));
        ReadResult readResult2 = singleReadResult2.blockingGet();
        returnedKeys =
                readResult2.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
//        assertEquals(Double.valueOf(1),getNumHits());
//        assertEquals(Double.valueOf(2),getNumMisses());

        //ensure size of returned key list is same as size of requested
        assertEquals(pks.size(), returnedKeys.size());
        //ensure no keys in 1 list that are not in the other
        assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
        assertTrue(CollectionUtils.subtract(pks, returnedKeys).isEmpty());

        //third reads SHOULD increment hits and gets, misses should stay same.
        Single<ReadResult> singleReadResult3 = tldbDelegator.getOne(pks.get(0), pack.setReadContext(readContext));
        ReadResult readResult3 = singleReadResult3.blockingGet();
        returnedKeys =
                readResult3.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());
        System.out.println(readResult3);
//        assertEquals(Double.valueOf(2),getNumHits());
//        assertEquals(Double.valueOf(2),getNumMisses());

        //ensure size of returned key list is same as size of requested
        assertEquals(pks.size(), returnedKeys.size());
        //ensure no keys in 1 list that are not in the other
        assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
        assertTrue(CollectionUtils.subtract(pks, returnedKeys).isEmpty());
    }

    @Test
    public void testGetMany_usingCache() throws JsonProcessingException {
        System.out.println("Running testGetMany_usingCache");
        //write one record to tldb
        List<String> pks = writeDnpUserRecords(tlDatabaseRx1, 10, null);

        //read record from TLDB
        ReadContext readContext = mock(ReadContext.class);

        TLDBDelegator.ReadContextPack pack = new TLDBDelegator.ReadContextPack();
        pack.setContextLogger(logger)
                .setLinking(false)
                .setLinkingOff(new HashSet<>())
                .setOwnerId("pfizer")
                .setRequesterMemberships(new HashSet<>())
                .setReadContext(readContext);

        //first read won't find in cache
        Single<ReadResult> singleReadResult = tldbDelegator.getMany(pks, pack.setReadContext(readContext));
        ReadResult readResult = singleReadResult.blockingGet();

//        assertEquals(Double.valueOf(0),getNumHits());
//        assertEquals(Double.valueOf(10),getNumMisses());
        List<String> returnedKeys =
                readResult.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());

        //ensure size of returned key list is same as size of requested
        assertEquals(pks.size(), returnedKeys.size());
        //ensure no keys in 1 list that are not in the other
        assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
        assertTrue(CollectionUtils.subtract(pks, returnedKeys).isEmpty());

        //second read should find in cache
        Single<ReadResult> singleReadResult2 = tldbDelegator.getMany(pks, pack.setReadContext(readContext));
        ReadResult readResult2 = singleReadResult2.blockingGet();

//        assertEquals(Double.valueOf(10),getNumHits());
//        assertEquals(Double.valueOf(10),getNumMisses());

        returnedKeys =
                readResult2.documents().stream().map(entry -> entry.primaryKey().get()).collect(Collectors.toList());

        //ensure size of returned key list is same as size of requested
        assertEquals(pks.size(), returnedKeys.size());
        //ensure no keys in 1 list that are not in the other
        assertTrue(CollectionUtils.subtract(returnedKeys, pks).isEmpty());
        assertTrue(CollectionUtils.subtract(pks, returnedKeys).isEmpty());

        for(String key: returnedKeys) {
            System.out.println(key);
        }

    }


    Double getNumHits() {
        return metricRegistry.getCounter(CACHE_GET_HIT).get().count();
    }
    Double getNumMisses() {
        return metricRegistry.getCounter(CACHE_GET_MISS).get().count();
    }

    /**
     * Helper function to write 1 or more DNP_USER records to db, with given content
     * @param database
     * @param num
     * @param dnpUserContent
     * @return list of primary keys
     */
    public List<String> writeDnpUserRecords(TLDatabaseRx database, int num, DnpUserContent dnpUserContent) {
        System.out.println("Loading " + num + " TEST Records into Worldview");
        List<String> pks = new ArrayList<>();
        String s = DNP_USER;
        if (dnpUserContent != null) {
            if (dnpUserContent.name != null) {
                s = replaceName(s, dnpUserContent.name);
            }
            if (dnpUserContent.college != null) {
                s = replaceCollege(s, dnpUserContent.college);
            }
        }
        for (int i = 0; i < num; i++) {
            String payload = replaceIdWithRandomId(s);
            WriteResult writeResult = database.insertOne(payload, new WriteContext("WriteLP"))
                    .blockingGet();
            String key = writeResult.getDocuments().get(0).getPrimaryKey();
            pks.add(key);
        }
        System.out.println("Done Loading " + num + " TEST Records");
        return pks;
    }

    // Used for dnp-user.json(the id field is "ID_PLACEHOLDER")
    private String replaceIdWithRandomId(String s) {
        String res = s.replaceFirst("ID_PLACEHOLDER", Guid.type1());
        return res;
    }

    // Used for dnp-user.json(the id field is "ID_PLACEHOLDER" and name field is "NAME_PLACEHOLDER)
    private String replaceName(String s, String name) {
        return s.replaceFirst("NAME_PLACEHOLDER", name);
    }

    // Used for dnp-user.json(the id field is "ID_PLACEHOLDER" and name field is "NAME_PLACEHOLDER)
    private String replaceCollege(String s, String college) {
        return s.replaceFirst("COLLEGE_PLACEHOLDER", college);
    }


}

