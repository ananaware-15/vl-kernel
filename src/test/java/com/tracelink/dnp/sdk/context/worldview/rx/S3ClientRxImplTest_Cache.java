package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.CaseUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.pipeline.businessRule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.reflect.Whitebox;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for the S3ClientRxImpl class
 */
//@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTest_Cache extends S3ClientTestBase {
    static S3ClientRxImpl s3ClientRxUnderTest;
    static S3ClientRxImpl unauthorizedS3ClientRxUnderTest;
    static String appName = "s3ClientAppRx-Tester";
    static String environment = "local";
    static String dataspace = "default";
    static String ownerId = "tracelink";
    static String solutionId = "solutionId";
    static String contextualOwnerId = "contextualOwnerId";
    static String partnerNodeId = "partnerNodeId";
    static String processNetworkId = "processNetworkId";

    private static MeterRegistry registry;
    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static MessageClientRx messageClientRxMock;
    private static EventClientRx eventClientRxMock;
    private static SolutionClient solutionClientMock;

    private static WvCacheConfig wvCacheConfig;
    private static WVCacheConfigurationSettings wvCacheConfigurationSettings;
    private static MemcachedClientDelegate memcachedClientDelegate;


    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientUnderTest() throws Exception {
        registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);

        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(S3ClientImpl.class, ModuleContext.builder().build());

        // load schemas
        List<String> schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"));

        SchemaValidator schemaValidator = new SchemaValidator(SchemaType.S3);

        dnpContextRxMock = Mockito.mock(DnpContextRx.class);
        dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Headers headersMock = Mockito.mock(Headers.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextRxMock.log()).thenReturn(contextLogger);

        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        Mockito.when(dnpPolicyClientRxImplMock.verify("policy that returns false")).thenReturn(Single.just(false));
        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);

        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);

        eventClientRxMock = Mockito.mock(EventClientRx.class);
        solutionClientMock = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClientMock.id())
                .thenReturn(solutionId);

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);

        messageClientRxMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    return Completable.complete();
                });

        wvCacheConfig = WvCacheConfig.builder()
                .withEnableS3Cache(true)
                .withEnableTLDBDataCache(true)
                .withEnableTLDBQueryCache(true)
                .withCacheTestMode(true)
                .withTldbDataCacheTTL(300)
                .build();

        wvCacheConfigurationSettings = WVCacheConfigurationSettings.ofWVDataStore(
                WVCacheConfigurationSettings.WVDataStoreType.MEMCACHED)
                .setAppName(appName)
                .setEnvName(environment)
                .setDataspace(dataspace)
                .build();

        memcachedClientDelegate = MemcachedClientDelegate.builder()
                .withVertx(vertx)
                .withWvCacheConfigurationSettings(wvCacheConfigurationSettings)
                .withMetricClient(DefaultMetricRegistry.instance(moduleContext))
                .build();

        S3ClientRxCacheAdapter s3ClientRxCacheAdapter = S3ClientRxCacheAdapterImpl.Builder.newInstance()
                .withMemcachedClient(buildMemcachedClient())
                .withWvCacheConfig(wvCacheConfig)
                .withLogger(contextLogger)
                .withMetricRegistry(new TLDBCacheMetricRegistry(S3ClientRxImplTest_Cache.class, moduleContext))
                .withCacheInvalidator(CacheInvalidator.newInstance(contextLogger))
                .build();

        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistry,
                schemaValidator,
                dnpPolicyClientRxImplMock,
                solutionClientMock,
                Mockito.mock(RedisClient.class),
                eventClientRxMock,
                messageClientRxMock,
                WvFactGenerationConfig.create(false, false),
                wvAccessControls,
                contextLogger,
                moduleContext,
                s3ClientRxCacheAdapter);

        s3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);
        unauthorizedS3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);

        PowerMockito.doReturn(false)
                .when((BaseS3Client) unauthorizedS3ClientRxUnderTest, "hasAccess", Mockito.anyString(),
                        Mockito.anyMap(), anyBoolean());
        PowerMockito.doReturn(Single.just(false))
                .when((BaseS3Client) unauthorizedS3ClientRxUnderTest, "hasAccess", Mockito.any(),
                        Mockito.anyString(), Mockito.anyBoolean());

        PowerMockito.doAnswer(invocation -> {
            TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
            String model = ResourceUtils.loadResource("s3/models/test-model.json");
            customization.setModel(model);
            String schemaId = invocation.getArgument(1);
            ObjectMapper mapper = new ObjectMapper();
            List<String> schemasMatched = new ArrayList<>();
            for (String schemaStr : schemas) {
                JsonNode schema = mapper.readTree(schemaStr);
                if (schema.get(JsonAttributes.OBJECT_TYPE).asText().equals(schemaId.split(".json")[0])) {
                    schemasMatched.add(schemaStr);
                }
            }
            List<SchemaRegistryInfo> schemaRegistryInfoList = schemaValidator.toRegistryInfoList(schemasMatched).get();
            schemaValidator.loadSchema(schemaRegistryInfoList);
            customization.setSchemaRegistryInfo(schemaRegistryInfoList.get(0));
            String rules = ResourceUtils.loadResource("s3/rules/test-rules.json");
            customization.setBusinessRuleValidatorManager(new BusinessRuleValidatorManager(rules, contextLogger));
            return Single.just(customization);
        }).when((BaseS3Client) s3ClientRxUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString());
    }

    @Test
    public void testPutAndGetModeledData() throws Exception {

        String testKey = "testPutAndGetModeledData";

        JsonObject jsonObject = getTestObject();

        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail(throwable.getMessage());
                })
                .test().awaitCount(1);

        // mock metadata for a modeled object
        mockMetadataForAModeledObject();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertTrue(response.containsKey("schemaId"));
                    Assert.assertTrue(response.containsKey("schemaVersion"));
                    Assert.assertTrue(response.containsKey("dataVersion"));
                    Assert.assertTrue(response.containsKey("description"));
                })
                .doOnError(throwable -> {
                    Assert.fail(throwable.getMessage());
                })
                .isEmpty()
                .map(isEmpty -> {
                    Assert.fail("is empty");
                    return isEmpty;
                })
                .test().awaitCount(1);
    }

    @Test
    public void testDeleteObject() {

        String testKey = "testDeleteObject";

        // put test object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, testKey.getBytes(), S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // try delete the test object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);          // expecting the result
        Assert.assertNull(err1[0]);

        // try to get the deleted object - expected to fail (key not found)
        final byte[][] out3 = {null};
        final Throwable[] err3 = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(result -> {
                    out3[0] = result;
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);

        Assert.assertNull(out3[0]);
        Assert.assertNull(err3[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testDeleteObjects() throws Exception {

        List<String> testKeys = new ArrayList<>();

        // put 10 test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-" + i;
            testKeys.add(key);
            s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out1[0] = response;
                    })
                    .doOnError(throwable -> {
                        err1[0] = throwable;
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out1[0]);
            Assert.assertNull(err1[0]);
        }

        // delete the test objects
        s3ClientRxUnderTest.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .doOnSuccess(response -> {
                    assertNotNull(response);
                    assertEquals(10, response.deleted().size());
                    assertEquals(0, response.errors().size());
                })
                .test().awaitCount(1).assertNoErrors();

        // try to get a deleted object - expecting to fail (key not found)
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0))
                .doOnSuccess(result -> {
                    assertNull(result);
                })
                .isEmpty()
                .map(isEmpty -> {
                    assertTrue(isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1).assertNoErrors();
    }

    // helpers
    public static JsonObject getTestObject() {
        return new JsonObject()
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
    }

    public static void mockMetadataForAModeledObject() throws Exception {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());
    }

    private static MemcachedClientRxImpl buildMemcachedClient() throws Exception {

        DnpHeaderData dnpHeaderData = mock(DnpHeaderData.class);
        when(dnpHeaderData.getAppName()).thenReturn(appName);
        SchemaValidator schemaValidator = mock(SchemaValidator.class);
        WvAccessControls wvAccessControls = mock(WvAccessControls.class);

        when(wvAccessControls.isAccessControlsDisabled()).thenReturn(true);
        when(wvAccessControls.hasAccess(anyString(), any(Map.class),
                any(DnpHeaderData.class),
                any(Boolean.class),
                any(SchemaValidator.class))).thenReturn(true);

        MemcachedClientRxImpl memcachedClientRx = MemcachedClientRxImpl.getMemcacheClientRx(
                contextLogger,
                ModuleContext.builder().build(),
                memcachedClientDelegate,
                dnpHeaderData,
                schemaValidator,
                wvAccessControls);


        Whitebox.setInternalState(memcachedClientRx, "memcachedClientDelegate", memcachedClientDelegate);

        return memcachedClientRx;
    }

}