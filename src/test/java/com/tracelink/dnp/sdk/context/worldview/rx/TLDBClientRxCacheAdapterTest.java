package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.configuration.LoggingConfiguration;
import com.tracelink.dnp.api.configuration.LoggingLevel;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.database.worldview.TLDBWithCachingTest;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.Mockito.times;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({BackendRegistries.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLDBClientRxCacheAdapterTest {
    private static final String DATASPACE = "EndToEndTest";
    private static final String APP = "wv";
    private static final String ENV = "local";

    private final Vertx vertx = Vertx.vertx();

    private static LoggingConfiguration loggingConfiguration;
    static {
        loggingConfiguration = new LoggingConfiguration();
        String[] loglevels = new String[] {"ROOT:DEBUG"};
        LoggingLevel level = new LoggingLevel();
        level.setLoggingLevels(loglevels);
        loggingConfiguration.setLoggingLevel(level);
    }

    private final ContextLogger logger = DnpLoggerFactory.builder()
                                                         .withDataspace(DATASPACE)
                                                         .withApplication(APP)
                                                         .withEventName("test-event")
                                                         .withLicensePlate("End2EndTest-LP")
                                                         .createLoggerWithLevelOnStartup(TLDBWithCachingTest.class,
                                                                                         loggingConfiguration);

    private static final String DB_NAME_1 = "wv-endToEndTest-db-1";

    private TLDBClientRxCacheAdapter tldbClientRxCacheAdapter;
    private MemcachedClientRx memcachedClientRx;
    private TLDBCacheMetricRegistry metricRegistry;
    private TLDBDataCacheConfig dataCacheConfig;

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
    public void before() {
        memcachedClientRx = Mockito.mock(MemcachedClientRx.class);
        PowerMockito.mockStatic(BackendRegistries.class);
        SimpleMeterRegistry simpleMeterRegistry = new SimpleMeterRegistry();
        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(simpleMeterRegistry);

        Whitebox.setInternalState(DefaultMetricRegistry.instance(),"registry",simpleMeterRegistry);

        //now create the metricRegistry
        metricRegistry = new TLDBCacheMetricRegistry(TLDBClientRxCacheAdapterImpl.class, APP);

        dataCacheConfig = TLDBDataCacheConfig.builder().from(JsonObject.fromJson(CONFIG_MAP).get()).build();
    }


    @Test
    public void testBuildDataCacheConfig() {
        JsonObject configMap = JsonObject.fromJson(CONFIG_MAP).get();
        TLDBDataCacheConfig dataCacheConfig = TLDBDataCacheConfig.builder().from(configMap).build();

        Assert.assertEquals(false, dataCacheConfig.isEnableTLDBDataCache());
        Assert.assertEquals(Integer.valueOf(800),dataCacheConfig.getTldbDataCacheTTL());

        configMap = JsonObject.fromJson(CONFIG_MAP_WITH_TYPOS).get();
        dataCacheConfig = TLDBDataCacheConfig.builder().from(configMap).build();
        //check that values were defaults, and no errors thrown
        Assert.assertEquals(false, dataCacheConfig.isEnableTLDBDataCache());
        Assert.assertEquals(Integer.valueOf(0),dataCacheConfig.getTldbDataCacheTTL());
    }

    @Test
    public void testGetFromCache_withCacheDisabled() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(false)
                                          .withTldbDataCacheConfig(getCacheConfig(false))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withMetricRegistry(metricRegistry).build();
        Set<String> pks = new HashSet<>();
        pks.add(READ_RESULT_ENTRY1_PK);

        Map<String,String> memcachedResult = new HashMap<>();
        memcachedResult.put(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1);
        Mockito.when(memcachedClientRx.get(pks)).thenReturn(Single.just(memcachedResult));
        Maybe result = tldbClientRxCacheAdapter.getFromCache(pks);
        Assert.assertEquals(Maybe.empty(), result);

        Object out1[] = {null};
        Object err1[] = {null};

        tldbClientRxCacheAdapter.getFromCache(pks)
                                .doOnComplete(() -> {
                                    out1[0] = "complete";
                                })
                                .doOnSuccess(response -> {
                                    out1[0] = response;
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                })
                                 .test().awaitCount(1);

        Assert.assertNotNull(out1[0]);
        Assert.assertEquals("complete", out1[0]);
        Assert.assertNull(err1[0]);
    }

    private TLDBDataCacheConfig getCacheConfig(boolean cacheEnabled) {
        JsonObject configMap = JsonObject.fromJson(CONFIG_MAP).get();
        configMap.put("enableTLDBDataCache",cacheEnabled);
        TLDBDataCacheConfig dataCacheConfig = TLDBDataCacheConfig.builder().from(configMap).build();
        return dataCacheConfig;
    }

    @Test
    public void testInvalidateCacheEntry_WithEmptyKey() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        CacheInvalidator cacheInvalidator = CacheInvalidator.newInstance(this.logger);

        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withCacheInvalidator(cacheInvalidator)
                                          .withMetricRegistry(metricRegistry).build();

        Completable completable = Completable.complete();
        Mockito.when(memcachedClientRx.delete(Mockito.anyString())).thenReturn(completable);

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
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withCacheInvalidator(cacheInvalidator)
                                          .withMetricRegistry(metricRegistry).build();

        Completable completable = Completable.complete();
        Mockito.when(memcachedClientRx.delete(Mockito.anyString())).thenReturn(completable);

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
        Mockito.verify(memcachedClientRx,times(1)).delete("wv:abc#1");
        Mockito.verify(memcachedClientRx,times(1)).delete("wv:abc#2");
        Mockito.verify(memcachedClientRx,times(1)).delete("wv:abc#3");

        Assert.assertEquals(Double.valueOf(3), getNumDeleteHits(metricRegistry));
        Assert.assertEquals(Double.valueOf(0), getNumDeleteErrors(metricRegistry));
    }

    @Test
    public void testInvalidateCacheEntry_WithLegitKeyAndError() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        CacheInvalidator cacheInvalidator = CacheInvalidator.newInstance(this.logger);

        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withCacheInvalidator(cacheInvalidator)
                                          .withMetricRegistry(metricRegistry).build();

        Completable completable = Completable.complete();
        Mockito.when(memcachedClientRx.delete(Mockito.anyString())).thenReturn(completable);

        //now try with legit key - and error thrown by the cacheInvalidator
        List<String> keysToInvalidate = null;

        Object out1[] = {null};
        Object err1[] = {null};

        //the error to throw on the 2nd record
        Mockito.when(memcachedClientRx.delete("wv:abc#2")).thenThrow(RuntimeException.class);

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
        Mockito.verify(memcachedClientRx,times(1)).delete("wv:abc#1");
        Mockito.verify(memcachedClientRx,times(1)).delete("wv:abc#2");
        Mockito.verify(memcachedClientRx,times(1)).delete("wv:abc#3");
        Assert.assertEquals(Double.valueOf(2), getNumDeleteHits(metricRegistry));
        Assert.assertEquals(Double.valueOf(1), getNumDeleteErrors(metricRegistry));
    }

    @Test
    public void testGetFromCache_withCacheEnabled_withCacheHit() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();

        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withMetricRegistry(metricRegistry).build();
        Set<String> pks = new HashSet<>();
        pks.add(READ_RESULT_ENTRY1_PK);

        Map<String,String> memcachedResult = new HashMap<>();
        memcachedResult.put(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1);
        Mockito.when(memcachedClientRx.get(Mockito.anySet())).thenReturn(Single.just(memcachedResult));

        Object out1[] = {null};
        Object err1[] = {null};

        tldbClientRxCacheAdapter.getFromCache(pks)
                                .doOnComplete(() -> {
                                    System.out.println("complete");
                                })
                                .doOnSuccess(response -> {
                                    out1[0] = response;
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                })
                                .test().awaitCount(1);

        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);
        Assert.assertEquals(Double.valueOf(1), getNumHits(metricRegistry));
        Assert.assertEquals(Double.valueOf(0), getNumMisses(metricRegistry));
    }

    @Test
    public void testGetFromCache_withCacheEnabled_withCacheMiss() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withMetricRegistry(metricRegistry).build();
        Set<String> pks = new HashSet<>();
        pks.add(READ_RESULT_ENTRY1_PK);


        Map<String,String> memcachedResult = new HashMap<>();
        memcachedResult.put(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1);
        Mockito.when(memcachedClientRx.get(pks)).thenReturn(Single.just(memcachedResult));

        Object out1[] = {null};
        Object err1[] = {null};
        Set<String> bogusPks = new HashSet<>();
        bogusPks.add("some nonexistent key");

        Mockito.when(memcachedClientRx.get(bogusPks)).thenReturn(Single.error(new NotFoundException("key non found " +
                                                                                                            "in " +
                                                                                                            "cache")));

        tldbClientRxCacheAdapter.getFromCache(bogusPks)
                                .doOnComplete(() -> {
                                    System.out.println("complete");
                                })
                                .doOnSuccess(response -> {
                                    out1[0] = response;
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                })
                                .test().awaitCount(1);

        Assert.assertNull(err1[0]);
        Assert.assertEquals(Double.valueOf(0), getNumHits(metricRegistry));
        Assert.assertEquals(Double.valueOf(1), getNumMisses(metricRegistry));
    }

    @Test
    public void testPutToCache_withCacheEnabled() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withMetricRegistry(metricRegistry).build();

        WorldviewReadResultImpl readResult = this.getTestReadResult(1);

        String PK = readResult.documents().get(0).primaryKey().get();
        String VALUE = Json.encode(readResult.documents().get(0)).get();

        Map<String,String> memcachedResult = new HashMap<>();
        memcachedResult.put(PK, VALUE);

        Set<String> pks = Set.of(PK);
        Mockito.when(memcachedClientRx.get(pks)).thenReturn(Single.just(memcachedResult));

        Object out1[] = {null};
        Object err1[] = {null};


        Mockito.when(memcachedClientRx.set(PK,VALUE)).thenReturn(Single.just(Boolean.TRUE));

        tldbClientRxCacheAdapter.putToCache(readResult)
                                .doOnSuccess(response -> {
                                    out1[0] = response;
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                    throwable.printStackTrace();
                                })
                                .test().awaitCount(1);

        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);
        Assert.assertEquals(Double.valueOf(1), getNumPuts(metricRegistry));
        Assert.assertEquals(Double.valueOf(0), getNumPutErrors(metricRegistry));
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
    public void testPutToCache_withCacheEnabled_withPutError() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withMetricRegistry(metricRegistry).build();

        TestReadResult testReadResult = new TestReadResult(this.getTestReadResult(3));

        List<Map<String,String>> cacheValues = this.getTestCacheValues(testReadResult.readResult);

        //succeed on the first document, make memcacheRx fail on second 2.
        Mockito.when(memcachedClientRx.set(Mockito.eq(testReadResult.pkForEntry(0)),
                                           Mockito.anyString())).thenReturn(Single.just(Boolean.TRUE));

        Mockito.when(memcachedClientRx.set(Mockito.eq(testReadResult.pkForEntry(1)),
                                           Mockito.anyString())).thenReturn(Single.error(new RuntimeException("oops1")));

        Mockito.when(memcachedClientRx.set(Mockito.eq(testReadResult.pkForEntry(2)),
                                           Mockito.anyString())).thenReturn(Single.error(new RuntimeException("oops2")));
        Object out1[] = {null};
        Object err1[] = {null};

        tldbClientRxCacheAdapter.putToCache(testReadResult.readResult)
                                .doOnSuccess(response -> {
                                    out1[0] = response;
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                    throwable.printStackTrace();
                                })
                                .test().awaitCount(1);

        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);
        Assert.assertEquals(Double.valueOf(1), getNumPuts(metricRegistry));
        Assert.assertEquals(Double.valueOf(2), getNumPutErrors(metricRegistry));
    }

    @Test
    public void testDeleteFromCache_withCacheEnabled_withDeleteError() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withCacheInvalidator(CacheInvalidator.newInstance(logger))
                                          .withMetricRegistry(metricRegistry).build();

        TestReadResult testReadResult = new TestReadResult(this.getTestReadResult(3));

        List<Map<String,String>> cacheValues = this.getTestCacheValues(testReadResult.readResult);

        //succeed on the 1st and 3rd document, make fail on second 1.
        Mockito.when(memcachedClientRx.delete(Mockito.eq(testReadResult.pkForEntry(0)))).thenReturn(Completable.complete());
        Mockito.when(memcachedClientRx.delete(Mockito.eq(testReadResult.pkForEntry(1)))).thenReturn(Completable.error(new RuntimeException("oops")));
        Mockito.when(memcachedClientRx.delete(Mockito.eq(testReadResult.pkForEntry(2)))).thenReturn(Completable.complete());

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
    public void testPutToCache_withCacheEnabled_items10() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();

        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withMetricRegistry(metricRegistry).build();

        WorldviewReadResultImpl readResult = this.getTestReadResult(10);

        for(ReadResultEntry entry: readResult.documents()) {
            Map<String,String> memcachedResult = new HashMap<>();
            String key = entry.primaryKey().get();
            String value = Json.encode(entry).get();
            memcachedResult.put(key, value);

            HashSet<String> pks = new HashSet<>();
            pks.add(entry.primaryKey().get());

            Mockito.when(memcachedClientRx.get(pks)).thenReturn(Single.just(memcachedResult));
            Mockito.when(memcachedClientRx.set(entry.primaryKey().get(),value)).thenReturn(Single.just(Boolean.TRUE));
        }

        Object out1[] = {null};
        Object err1[] = {null};

        tldbClientRxCacheAdapter.putToCache(readResult)
                                .doOnSuccess(response -> {
                                    out1[0] = response;
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                    throwable.printStackTrace();
                                })
                                .test().awaitCount(1);

        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);
        Assert.assertEquals(Double.valueOf(10), getNumPuts(metricRegistry));
        Assert.assertEquals(Double.valueOf(0), getNumPutErrors(metricRegistry));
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

    @Test
    public void testPutToCache_withCacheDisabled() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();
        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(false)
                                          .withTldbDataCacheConfig(getCacheConfig(false))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withMetricRegistry(metricRegistry).build();
        Set<String> pks = new HashSet<>();
        pks.add(READ_RESULT_ENTRY1_PK);

        Map<String,String> memcachedResult = new HashMap<>();
        memcachedResult.put(READ_RESULT_ENTRY1_PK, READ_RESULT_ENTRY1);
        Mockito.when(memcachedClientRx.get(Mockito.anySet())).thenReturn(Single.just(memcachedResult));

        Object out1[] = {null};
        Object err1[] = {null};

        WorldviewReadResultImpl impl = new WorldviewReadResultImpl();
        WorldviewReadResultEntryImpl entryImpl = Json.decodeValue(READ_RESULT_ENTRY1,
                                                                  WorldviewReadResultEntryImpl.class).get();

        Whitebox.setInternalState(entryImpl, "primaryKey", READ_RESULT_ENTRY1_PK);
        impl.documents().add(entryImpl);

        Mockito.when(memcachedClientRx.set(Mockito.any(String.class),Mockito.any(String.class))).thenReturn(Single.just(Boolean.TRUE));

        tldbClientRxCacheAdapter.putToCache(impl)
                                .doOnSuccess(response -> {
                                    out1[0] = response;
                                })
                                .doOnError(throwable -> {
                                    err1[0] = throwable;
                                    throwable.printStackTrace();
                                })
                                .test().awaitCount(1);

        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);
        Assert.assertEquals(Double.valueOf(0), getNumPuts(metricRegistry));
        Assert.assertEquals(Double.valueOf(0), getNumPutErrors(metricRegistry));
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


    Double getNumHits(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET_HIT).get().count();
    }
    Double getNumMisses(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET_MISS).get().count();
    }
    Double getNumPuts(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_PUT).get().count();
    }
    Double getNumPutErrors(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_PUT_ERROR).get().count();
    }
    Double getNumDeleteHits(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_HIT).get().count();
    }
    Double getNumDeleteMisses(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_MISS).get().count();
    }
    Double getNumDeleteErrors(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_DELETE_ERROR).get().count();
    }
}