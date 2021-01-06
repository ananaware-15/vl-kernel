package com.tracelink.dnp.sdk.context.worldview.rx;

import com.oracle.truffle.js.builtins.ConstructorBuiltinsFactory;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.NotFoundException;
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
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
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

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({BackendRegistries.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLDBClientRxCacheAdapterTest {
    private static final String DATASPACE = "EndToEndTest";
    private static final String APP = "wv";
    private static final String ENV = "local";

    private final Vertx vertx = Vertx.vertx();

    private final ContextLogger logger = DnpLoggerFactory.builder()
                                                         .withDataspace(DATASPACE)
                                                         .withApplication(APP)
                                                         .withEventName("test-event")
                                                         .withLicensePlate("End2EndTest-LP")
                                                         .createLogger(TLDBWithCachingTest.class);
    {
        logger.addContextParam("TestParam", "TestParamVal");
    }

    private static final String DB_NAME_1 = "wv-endToEndTest-db-1";

    private TLDBClientRxCacheAdapter tldbClientRxCacheAdapter;
    private MemcachedClientRx memcachedClientRx;
    private TLDBCacheMetricRegistry metricRegistry;
    private TLDBDataCacheConfig dataCacheConfig;

    private final String READ_RESULT_ENTRY1_PK = "wv:dnp-user-schema#REPLACEe6d-3960-11eb-9a44-15ad8ad9775a";
    private final String READ_RESULT_ENTRY1 = ResourceUtils.loadResource("/data/cache/read-result-entry1.json");

    private final String CONFIG_MAP = ResourceUtils.loadResource("data/cache/config-map.json");
    private final String CONFIG_MAP_WITH_TYPOS = ResourceUtils.loadResource("data/cache/config-map-with-typos.json");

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
        Assert.assertEquals(Double.valueOf(1), getNumGets(metricRegistry));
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
        Assert.assertEquals(Double.valueOf(1), getNumGets(metricRegistry));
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

        WorldviewReadResultImpl readResult = this.getTestEntry(1);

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

    @Test
    public void testPutToCache_withCacheEnabled_items10() {
        TLDBClientRxCacheAdapterImpl.Builder builder = TLDBClientRxCacheAdapter.builder();

        tldbClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                                          .withTldbDataCacheConfig(getCacheConfig(true))
                                          .withLogger(logger)
                                          .withMemcachedClient(memcachedClientRx)
                                          .withMetricRegistry(metricRegistry).build();

        WorldviewReadResultImpl readResult = this.getTestEntry(10);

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

    private WorldviewReadResultImpl getTestEntry(int num) {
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

    Double getNumGets(TLDBCacheMetricRegistry metricRegistry) {
        return metricRegistry.getCounter(TLDBCacheMetricRegistry.TLDBCacheMetricsEnum.CACHE_GET).get().count();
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
}