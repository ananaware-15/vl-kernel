package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wvcache.rx.datacache.LoadedData;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.reactivex.Single;
import io.vertx.micrometer.backends.BackendRegistries;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({BackendRegistries.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class S3ClientRxCacheAdapterTest {

    private final ContextLogger logger = UnitTestUtils.createUnitTestLogger(S3ClientRxCacheAdapterTest.class);
    private final ModuleContext moduleContext = ModuleContext.builder().build();
    private S3ClientRxCacheAdapter s3ClientRxCacheAdapter;
    private MemcachedClientRxImpl memcachedClientRx;
    private TLDBCacheMetricRegistry metricRegistry;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
    static String testKey = "test-json-object";

    private final String s3Key = s3TypeEnum.toString().toLowerCase() + "/" + dataspace + "/" + appName + "/" + testKey;
    private final JsonObject s3Object = new JsonObject()
            .put("schemaId", "user-schema.json")
            .put("schemaVersion", 1)
            .put("data", new JsonObject()
                    .put("firstName", "Mickey")
                    .put("lastName", "Mouse")
                    .put("phone", "1234567890")
                    .put("address", new JsonObject()
                            .put("addressLine1", "123 New Street")
                            .put("addressLine2", "Suite 100")
                            .put("city", "Boston")
                            .put("state", "Massachusetts")
                            .put("country", "USA")
                            .put("zip", 12345)
                    )
            );

    @Before
    public void before() {
        memcachedClientRx = mock(MemcachedClientRxImpl.class);
        PowerMockito.mockStatic(BackendRegistries.class);
        SimpleMeterRegistry simpleMeterRegistry = new SimpleMeterRegistry();
        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(simpleMeterRegistry);

        Whitebox.setInternalState(DefaultMetricRegistry.instance(moduleContext), "registry", simpleMeterRegistry);

        //create the metricRegistry
        metricRegistry = new TLDBCacheMetricRegistry(TLDBClientRxCacheAdapterImpl.class, moduleContext);
    }

    @Test
    public void testGetWithLoader() {
        S3ClientRxCacheAdapterImpl.Builder builder = S3ClientRxCacheAdapter.builder();
        s3ClientRxCacheAdapter = builder.withWvCachingEnabled(true)
                .withWvCacheConfig(WvCacheConfig.builder().withEnableS3Cache(true).build())
                .withLogger(logger)
                .withMemcachedClient(memcachedClientRx)
                .withMetricRegistry(metricRegistry).build();

        Map<String, String> memcachedResult = new HashMap<>();
        memcachedResult.put(s3Key, s3Object.toString());

        when(memcachedClientRx.getWithLoader(anySet(), any(S3ObjectLoader.class), any(ContextLogger.class), any(RequestAccessControl.Builder.class)))
                .thenReturn(Single.just(Map.of(s3Key, s3Object.toString())));

        moduleContext.getConfigMap().put("enableS3DataCache", true);
        moduleContext.getConfigMap().put("enableTLDBDataCacheTestMode", true);
        moduleContext.getConfigMap().put("cacheMaxValueSize", 5242880);
        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        WvCacheConfig cacheConfig = WvCacheConfig.builder().from(config).build();

        S3ObjectLoader mockS3ObjectLoader = new S3ObjectLoader(cacheConfig) {
            @Override
            public Single<LoadedData> load(Set<String> keys) {
                return Single.just(new LoadedData(Map.of(s3Key, s3Object.toString()),
                        Map.of(s3Key, s3Object.getString(JsonAttributes.SCHEMA_ID))));
            }
        };

        s3ClientRxCacheAdapter.getWithLoader(s3Key, mockS3ObjectLoader, logger, mock(DnpHeaderData.class), false, new HashSet<>(), false, mock(TLAuthzTokenClient.class))
                .doOnSuccess(response -> {
                    Assert.assertEquals(s3Object.toString(), response.toString());
                })
                .doOnError(throwable -> {
                    Assert.fail(throwable.getMessage());
                })
                .test().awaitCount(1);
    }
}