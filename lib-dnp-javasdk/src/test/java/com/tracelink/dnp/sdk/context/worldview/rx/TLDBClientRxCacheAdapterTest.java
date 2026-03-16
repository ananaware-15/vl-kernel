package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.model.context.ReadContext;
import com.tracelink.wv.utils.common.model.misc.PagingInfoWrapper;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.TLDBSchema;
import com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.rx.datacache.LoadedData;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.worldview.common.TLDBPagingInfoMap.PAGING_INFO_KEY_PREFIX;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PrepareForTest({WorldviewMetricRegistry.class, MemcachedClientRxImpl.class,BackendRegistries.class,WorldviewDatabaseUtils.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})

public class TLDBClientRxCacheAdapterTest {

    private final ContextLogger logger = UnitTestUtils.createUnitTestLogger(TLDBClientRxCacheAdapterTest.class);
    private final ModuleContext moduleContext = ModuleContext.builder().build();
    private TLDBClientRxCacheAdapter tldbClientRxCacheAdapter;
    private MemcachedClientRxImpl memcachedClientRx;
    private TLDBCacheMetricRegistry metricRegistry;
    private WvAccessControls wvAccessControls;
    private final String READ_RESULT_ENTRY1_PK = "wv:dnp-user-schema#REPLACEe6d-3960-11eb-9a44-15ad8ad9775a";
    private final String READ_RESULT_ENTRY1 = ResourceUtils.loadResource("/data/cache/read-result-entry1.json");

    private final String CONFIG_MAP = ResourceUtils.loadResource("data/cache/config-map.json");
    private final String CONFIG_MAP_WITH_TYPOS = ResourceUtils.loadResource("data/cache/config-map-with-typos.json");


    public Single<Pair<String,Object>> getCompletable(String key) {
        return Single.just(Pair.of(key,null))
               .flatMap(
                       pair ->
                           Completable.fromAction(() -> {
                               if (pair.getLeft().equals("7")) {
                                   throw new RuntimeException("exception");
                               }
                               System.out.println("action executing on " + key);
                            })
                            .toSingleDefault(pair)
                           .onErrorReturn(t -> Pair.of(key, t))
               );
    }

    @Before
    public void before() throws Exception {
        TestUtils.setupMicrometerMetrics();
        metricRegistry = new TLDBCacheMetricRegistry(TLDBClientRxCacheAdapterImpl.class, moduleContext);
        memcachedClientRx = mock(MemcachedClientRxImpl.class);
    }

    @After
    public void afterEach() {
        BackendRegistries.getDefaultNow().clear();
    }

    @Test
    public void testGetWithLoader() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withWvCacheConfig(getCacheConfig(true, false))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withMetricRegistry(metricRegistry).build();
        Set<String> pks = new HashSet<>();
        pks.add(READ_RESULT_ENTRY1_PK);

        Map<String,String> memcachedResult = new HashMap<>();
        memcachedResult.put(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1);

        when(memcachedClientRx.getWithLoader(any(Set.class), any(DataLoader.class), any(ContextLogger.class),
                any(RequestAccessControl.Builder.class)))
               .thenReturn(Single.just(Map.of(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1)));
        //WorldviewReadResultImpl readResult = Json.decodeValue(READ_RESULT_ENTRY1, WorldviewReadResultImpl.class)
        // .get();

        var cacheConfig = mock(WvCacheConfig.class);
        when(cacheConfig.isEnableTLDBDataCache()).thenReturn(true);
        when(cacheConfig.isCacheTestMode()).thenReturn(true);

        TLDBDataLoader mockDataLoader = mock(TLDBDataLoader.class);
        ReadContext readContext = mock(ReadContext.class);
        TLDBDataLoader loader = new TLDBDataLoader(cacheConfig) {
            @Override
            public Single<LoadedData> load(Set<String> keys) {
                return Single.just(new LoadedData(Map.of(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1), Collections.emptyMap()));
            }
        };

        Object out1[] = {null};
        Object err1[] = {null};

        tldbClientRxCacheAdapter.getWithLoader(pks, mockDataLoader, logger, readContext)
                                .doOnSuccess(response -> {
                                    WorldviewReadResultImpl rr = ((WorldviewReadResultImpl)response);
                                    Assert.assertEquals(READ_RESULT_ENTRY1_PK,
                                                        rr.documents().get(0).primaryKey().get());
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                })
                                .test().awaitCount(1);

        Assert.assertNull(err1[0]);

        //now run again with a single key - instead of a set
        tldbClientRxCacheAdapter.getWithLoader(READ_RESULT_ENTRY1_PK, mockDataLoader, logger, readContext)
                                .doOnSuccess(response -> {
                                    WorldviewReadResultImpl rr = ((WorldviewReadResultImpl)response);
                                    Assert.assertEquals(READ_RESULT_ENTRY1_PK,
                                                        rr.documents().get(0).primaryKey().get());
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                })
                                .test().awaitCount(1);

        Assert.assertNull(err1[0]);
    }

    private WvCacheConfig getCacheConfig(boolean dataCacheEnabled, boolean queryCacheEnabled) {
        JsonObject configMap = JsonObject.fromJson(CONFIG_MAP).get();
        configMap.put("enableTLDBDataCache",dataCacheEnabled);
        configMap.put("enableTLDBQueryCache",queryCacheEnabled);
        WvCacheConfig dataCacheConfig = WvCacheConfig.builder().from(configMap).build();
        return dataCacheConfig;
    }

    @Test
    public void testInvalidateCacheEntry_WithEmptyKey() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        CacheInvalidator cacheInvalidator = CacheInvalidator.newInstance(this.logger);

        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withWvCacheConfig(getCacheConfig(true, false))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withCacheInvalidator(cacheInvalidator)
                                          .withMetricRegistry(metricRegistry).build();

        Completable completable = Completable.complete();
        when(memcachedClientRx.delete(Mockito.anyString())).thenReturn(completable);

        //try with empty string first - should get EmptyResult
        List<String> keysToInvalidate = List.of();

        Object out1[] = {null};
        Object err1[] = {null};

        tldbClientRxCacheAdapter.invalidateByKeys(keysToInvalidate)
                                .doOnComplete(() -> {
                                    System.out.println("complete");
                                })
                                .doOnNext(response -> {
                                    out1[0] = response;
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                })
                                .test().awaitCount(5);

        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);
        Assert.assertTrue(out1[0] instanceof CacheInvalidator.Result);
        Assert.assertTrue(((CacheInvalidator.Result) out1[0]).isEmpty());

        Mockito.verify(memcachedClientRx,times(0)).delete(Mockito.anyString());
    }

    @Test
    public void testInvalidateCacheEntry_WithLegitKeys() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        CacheInvalidator cacheInvalidator = CacheInvalidator.newInstance(this.logger);

        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withWvCacheConfig(getCacheConfig(true, false))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withCacheInvalidator(cacheInvalidator)
                                          .withMetricRegistry(metricRegistry).build();

        Completable completable = Completable.complete();
        when(memcachedClientRx.lockAndDelete(Mockito.anyString())).thenReturn(completable);

        //now try with legit keys - no errors
        //try with empty string first - should get EmptyResult
        List<String> keysToInvalidate = null;
        keysToInvalidate = List.of("wv:abc#1", "wv:abc#2", "wv:abc#3");
        Object out1[] = {null};
        Object err1[] = {null};

        List<CacheInvalidator.Result> results = new ArrayList<>();
        tldbClientRxCacheAdapter.invalidateByKeys(keysToInvalidate)
                                .doOnComplete(() -> {
                                    System.out.println("complete");
                                })
                                .doOnNext(response -> {
                                    results.add(response);
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                    throwable.printStackTrace();
                                    Assert.fail("doOnError invoked during test");
                                })
                                .test().awaitCount(1);

        Assert.assertTrue(results.size() == 3);
        for (int i = 0; i < 3; i++) {
            Assert.assertTrue(results.get(i).getEffectiveKey().equals(keysToInvalidate.get(i)));
        }
        Mockito.verify(memcachedClientRx,times(1)).lockAndDelete("wv:abc#1");
        Mockito.verify(memcachedClientRx,times(1)).lockAndDelete("wv:abc#2");
        Mockito.verify(memcachedClientRx,times(1)).lockAndDelete("wv:abc#3");

        Assert.assertEquals(Double.valueOf(3), getNumDeleteHits(metricRegistry));
        Assert.assertEquals(Double.valueOf(0), getNumDeleteErrors(metricRegistry));
    }

    @Test
    public void testInvalidateCacheEntry_WithLegitKeyAndError() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        CacheInvalidator cacheInvalidator = CacheInvalidator.newInstance(this.logger);

        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withWvCacheConfig(getCacheConfig(true, false))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withCacheInvalidator(cacheInvalidator)
                                          .withMetricRegistry(metricRegistry).build();

        Completable completable = Completable.complete();
        when(memcachedClientRx.lockAndDelete(Mockito.anyString())).thenReturn(completable);

        //now try with legit key - and error thrown by the cacheInvalidator
        List<String> keysToInvalidate = null;

        Object out1[] = {null};
        Object err1[] = {null};

        //the error to throw on the 2nd record
        when(memcachedClientRx.lockAndDelete("wv:abc#2")).thenThrow(RuntimeException.class);

        keysToInvalidate = List.of("wv:abc#1", "wv:abc#2", "wv:abc#3");
        List<CacheInvalidator.Result> results2 = new ArrayList<>();

        tldbClientRxCacheAdapter.invalidateByKeys(keysToInvalidate)
                                .doOnComplete(() -> {
                                    System.out.println("complete");
                                })
                                .doOnNext(response -> {
                                    results2.add(response);
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                })
                                .test().awaitCount(1);

        Assert.assertTrue(results2.size()==3);
        for(int i=0; i<3; i++) {
            Assert.assertTrue(results2.get(i).getEffectiveKey().equals(keysToInvalidate.get(i)));
        }

        //verify the 2nd record reported the failure
        Assert.assertEquals("wv:abc#2", results2.get(1).getEffectiveKey());
        Assert.assertEquals(Boolean.FALSE, results2.get(1).getSuccess());
        Assert.assertTrue(results2.get(1).getThrowable() instanceof RuntimeException);
        Mockito.verify(memcachedClientRx,times(1)).lockAndDelete("wv:abc#1");
        Mockito.verify(memcachedClientRx,times(1)).lockAndDelete("wv:abc#2");
        Mockito.verify(memcachedClientRx,times(1)).lockAndDelete("wv:abc#3");
        Assert.assertEquals(Double.valueOf(2), getNumDeleteHits(metricRegistry));
        Assert.assertEquals(Double.valueOf(1), getNumDeleteErrors(metricRegistry));
    }

    private List<Map<String,String>> getTestCacheValues(WorldviewReadResultImpl readResult) {
        List<Map<String,String>> result = new ArrayList<>();

        for(ReadResultEntry entry: readResult.documents()) {
            Map<String,String> cacheEntry = new HashMap<>();
            cacheEntry.put(entry.primaryKey().get(), entry.payload().get());
            result.add(cacheEntry);
        }

        return result;
    }

    class TestReadResult {
        public TestReadResult(WorldviewReadResultImpl val) {
            readResult = val;
        }
        public WorldviewReadResultImpl readResult;
        public String pkForEntry(int num) {
            return readResult.documents().get(num).primaryKey().get();
        }
        public String payloadForEntry(int num) {
            return Json.encode(readResult.documents().get(num).payload().get()).get();
        }
        public List<String> entryPksAsList() {
            List<String> result = new ArrayList<>();
            readResult.documents().stream().forEachOrdered(entry -> result.add(entry.primaryKey().get()));
            return result;
        }
    }

    @Test
    public void testDeleteFromCache_withCacheEnabled_withDeleteError() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withWvCacheConfig(getCacheConfig(true, false))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withCacheInvalidator(CacheInvalidator.newInstance(logger))
                                          .withMetricRegistry(metricRegistry).build();

        TestReadResult testReadResult = new TestReadResult(this.getTestReadResult(3));

        List<Map<String,String>> cacheValues = this.getTestCacheValues(testReadResult.readResult);

        //succeed on the 1st and 3rd document, make fail on second 1.
        when(memcachedClientRx.lockAndDelete(eq(testReadResult.pkForEntry(0)))).thenReturn(Completable.complete());
        when(memcachedClientRx.lockAndDelete(eq(testReadResult.pkForEntry(1)))).thenReturn(Completable.error(new RuntimeException("oops")));
        when(memcachedClientRx.lockAndDelete(eq(testReadResult.pkForEntry(2)))).thenReturn(Completable.complete());

        Object out1[] = {null};
        Object err1[] = {null};

        tldbClientRxCacheAdapter.invalidateByKeys(testReadResult.entryPksAsList())
                                .doOnNext(response -> {
                                    out1[0] = response;
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                    throwable.printStackTrace();
                                })
                                .test().awaitCount(1).assertNoErrors();

        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);
        Assert.assertEquals(Double.valueOf(2), getNumDeleteHits(metricRegistry));
        Assert.assertEquals(Double.valueOf(1), getNumDeleteErrors(metricRegistry));
    }

    @Test
    public void testAddPagingInfo_whenMemcachedSetFails_shouldReturnGeneratedKey() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                .withWvCacheConfig(getCacheConfig(true, false))
                .withLogger(logger)
                .withMemcachedClient(memcachedClientRx)
                .withMetricRegistry(metricRegistry).build();

        when(memcachedClientRx.set(anyString(), anyInt(), anyString()))
                .thenReturn(Single.error(new RuntimeException("memcached set failed")));

        String pagingInfoKey = tldbClientRxCacheAdapter
                .addPagingInfo(new PagingInfoWrapper().withRocksdbPagingInfo("paging-token"), 30)
                .blockingGet();

        Assert.assertTrue(pagingInfoKey.startsWith(PAGING_INFO_KEY_PREFIX));
        Mockito.verify(memcachedClientRx, times(1)).set(anyString(), anyInt(), anyString());
    }

    private WorldviewReadResultImpl getTestReadResult(int num) {
        List<TestRecord> data = getTestRecords(num);
        WorldviewReadResultImpl impl = new WorldviewReadResultImpl();
        for(int i=0; i<num; i++) {
            WorldviewReadResultEntryImpl entryImpl = Json.decodeValue(data.get(i).value,
                                                                      WorldviewReadResultEntryImpl.class).get();
            Whitebox.setInternalState(entryImpl, "primaryKey", data.get(i).key);
            impl.documents().add(entryImpl);
        }
        return impl;
    }

    class TestRecord {
        TestRecord(String k, String v) {
            key = k;
            value = v;
        }
        String key;
        String value;
    }

    List<TestRecord> getTestRecords(int count) {
        List<TestRecord> pairs = new ArrayList<>();
        for(int i=0; i<count; i++) {
            String key = READ_RESULT_ENTRY1_PK.replace("REPLACE",String.format("%05d", i));
            String value = READ_RESULT_ENTRY1.replace("REPLACE",String.format("%05d", i));
            pairs.add(new TestRecord(key,value));
        }
        return pairs;
    }


    @Test
    public void testGetWithLoaderACDenied() throws Exception {
        MeterRegistry mockMeterRegistry = mock(MeterRegistry.class);
        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(mockMeterRegistry);

        MemcachedClientDelegate delegate = mock(MemcachedClientDelegate.class);
        when(delegate.getWithLoad(any(Set.class), any(DataLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Map.of(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1)));
        DnpHeaderData dnpHeaderData = mock(DnpHeaderData.class);
        ClientSchemaManager clientSchemaManager = mock(ClientSchemaManager.class);
        String schemaString = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema:v1.json");
        TLDBSchema baseSchema = new TLDBSchema();

        ObjectMapper objectMapper = new ObjectMapper();
        JsonNode jsonNode = objectMapper.readValue(schemaString, JsonNode.class);
        baseSchema.setSchemaNode(jsonNode);
        //  baseSchema = (TLDBSchema) baseSchema.getInstance("wv:dnp-user-schema:v1",1, 1L, "2021-02-26T15:00:00Z", schemaString, clientSchemaManager);
        when(clientSchemaManager.getSchema(anyString(),anyInt())).thenReturn(Optional.of(baseSchema));
        wvAccessControls = mock(WvAccessControls.class);
        when(wvAccessControls.isAccessControlsDisabled()).thenReturn(false);
        memcachedClientRx = MemcachedClientRxImpl.getMemcacheClientRx(logger,moduleContext, delegate,dnpHeaderData,clientSchemaManager,
                wvAccessControls, null);

        when(wvAccessControls.hasAccess(any(),any(RequestAccessControl.class),any(), eq(false))).thenCallRealMethod();
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        PowerMockito.mockStatic(WorldviewDatabaseUtils.class);
        PowerMockito.when(WorldviewDatabaseUtils.isEnableAccessControl()).thenReturn(true);
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                .withWvCacheConfig(getCacheConfig(true, false))
                .withLogger(logger)
                .withMemcachedClient(memcachedClientRx)
                .withMetricRegistry(metricRegistry).build();
        Set<String> pks = new HashSet<>();

        pks.add(READ_RESULT_ENTRY1_PK);

        Map<String,String> memcachedResult = new HashMap<>();
        memcachedResult.put(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1);
        var cacheConfig = mock(WvCacheConfig.class);
        when(cacheConfig.isEnableTLDBDataCache()).thenReturn(true);
        when(cacheConfig.isCacheTestMode()).thenReturn(true);

        TLDBDataLoader mockDataLoader = mock(TLDBDataLoader.class);
        ReadContext readContext = spy(ReadContext.class);
        //readContext.setPartnerNodeIdsForOwner(List.of("random_owner_id"));
        TLDBDataLoader loader = new TLDBDataLoader(cacheConfig) {
            @Override
            public Single<LoadedData> load(Set<String> keys) {
                return Single.just(new LoadedData(Map.of(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1), Collections.emptyMap()));
            }
        };

        Object out1[] = {null};
        Object err1[] = {null};

        tldbClientRxCacheAdapter.getWithLoader(pks, mockDataLoader, logger, readContext)
                .doOnSuccess(response -> {
                    WorldviewReadResultImpl rr = ((WorldviewReadResultImpl)response);
                    //AC failure, no docs returned
                    Assert.assertEquals(0,
                            rr.documents().size());
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .test().awaitCount(1);

        Assert.assertNull(err1[0]);

    }


    Double getNumHits(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET_HIT).count();
    }
    Double getNumMisses(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET_MISS).count();
    }
    Double getNumPuts(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_PUT).count();
    }
    Double getNumPutErrors(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_PUT_ERROR).count();
    }
    Double getNumDeleteHits(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_HIT).count();
    }
    Double getNumDeleteMisses(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_MISS).count();
    }
    Double getNumDeleteErrors(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_ERROR).count();
    }
}