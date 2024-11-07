package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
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
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.common.util.WorldviewDatabaseUtils;
import com.tracelink.wv.utils.pipeline.rule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import com.tracelink.wvcache.CacheException;
import com.tracelink.wvcache.WVCacheCompartment;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.rx.datacache.DataLoader;
import com.tracelink.wvcache.rx.impl.MemCacheKey;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.jsonwebtoken.lang.Maps;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.DeletedObject;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests for the S3ClientRxImpl class
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTest_Versioning extends S3ClientTestBase {
    static S3ClientRxImpl s3ClientRxUnderTest;
    static S3ClientRxImpl s3ClientRxWithCacheUnderTest;
    static S3ClientRxImpl unauthorizedS3ClientRxWithCacheUnderTest;
    static S3ClientRxImpl s3ClientRxWithUnreachableCacheUnderTest;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String userId = "userId";
    static String ownerId = "tracelink";
    static String solutionId = "solutionId";
    static String contextualOwnerId = "contextualOwnerId";
    static String envName = "testEnv";
    static String partnerNodeId = "partnerNodeId";
    static String processNetworkId = "processNetworkId";

    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static MessageClientRx messageClientRxMock;
    private static EventClientRx eventClientRxMock;
    private static SolutionClient solutionClientMock;
    private static S3ClientRxImpl s3ClientRx;
    private static S3ClientRxImpl s3ClientRxWithCache;
    private static S3ClientRxImpl s3ClientRxWithUnreachableCache;
    private static S3ClientRxImpl unauthorizedS3ClientRx;
    private static S3ClientRxImpl unauthorizedS3ClientRxWithCache;
    private static MemcachedClientDelegate memcachedClientDelegate;
    private static MemcachedClientRxImpl memcachedClientRx;
    private static MemcachedClientRxImpl unauthorizedMemcachedClientRx;
    private static MemcachedClientRxImpl unreachableMemcachedClientRx;
    private static ClientSchemaManager clientSchemaManager;
    private static WvAccessControls wvAccessControls;
    private static WvAccessControls unauthorizedWvAccessControls;
    private static WorldviewMetricRegistry worldviewMetricRegistry;
    private static EventHeaders eventHeadersMock;
    private static WVCacheConfigurationSettings wvCacheConfigurationSettings;
    private static WvCacheConfig cacheCfg;
    private static List<String> schemas;

    public static final String LATEST_VERSION_GUID = "00000000-0000-0000-0000-000000000000";

    public static final String AWS_SERVICE_EXCEPTION = "aws service exception.";

    public static final DockerImageName MEMCACHED_IMAGE = DockerImageName.parse("memcached:1.6.6");
    public static final DockerImageName REDIS_IMAGE = DockerImageName.parse("redis:5.0.12");

    @ClassRule
    public static GenericContainer<?> memcached =
            new GenericContainer<>(MEMCACHED_IMAGE)
                    .withExposedPorts(11211);

    @ClassRule
    public static GenericContainer<?> redis =
            new GenericContainer<>(REDIS_IMAGE)
                    .withExposedPorts(6379);

    @Mock
    private S3Options s3OptionsMock = Mockito.mock(S3Options.class);

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientUnderTest() throws Exception {

        injectEnvironmentVariable("REDIS_ADDR", redis.getHost());
        injectEnvironmentVariable("REDIS_PORT", redis.getFirstMappedPort().toString());
        injectEnvironmentVariable("CACHE_ADDR", memcached.getHost());
        injectEnvironmentVariable("CACHE_PORT", memcached.getFirstMappedPort().toString());

        TestUtils.setupMicrometerMetrics();

        eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        Mockito.when(eventHeadersMock.userId()).thenReturn(userId);

        // init s3 metric registry
        worldviewMetricRegistry = new WorldviewMetricRegistry(S3ClientImpl.class, moduleContext);

        // load schemas
        schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"));

        clientSchemaManager = new ClientSchemaManager(SchemaType.S3);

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
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);

        eventClientRxMock = Mockito.mock(EventClientRx.class);
        solutionClientMock = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClientMock.id())
                .thenReturn(solutionId);

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);
        unauthorizedWvAccessControls = Mockito.mock(WvAccessControls.class);
        PowerMockito.when(unauthorizedWvAccessControls.hasAccess(anyString(), any(Map.class), any(DnpHeaderData.class), anyBoolean(), any(ClientSchemaManager.class)))
                .thenAnswer(inv -> {
                    return false;
                });

        messageClientRxMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    return Completable.complete();
                });

        wvCacheConfigurationSettings = WVCacheConfigurationSettings
                .WVCacheSettingBuilder
                .builder(WVCacheCompartment.WVDataStoreType.S3)
                .setAppName(appName)
                .setDataspace(dataspace)
                .setEnvName(envName)
                .build();

        MetricClient metricClient = DefaultMetricRegistry.instance(moduleContext);

        memcachedClientDelegate = MemcachedClientDelegate.builder()
                .withWvCacheConfigurationSettings(wvCacheConfigurationSettings)
                .withVertx(vertx)
                .withMetricClient(metricClient)
                .build();

        WorldviewDatabaseUtils.setEnableAccessControl(true);

        S3ClientRxImpl s3Client = getS3Client(false, false, false, wvCacheConfigMock);
        MemcachedClientDelegate memcachedClientDelegateMock = PowerMockito.spy(memcachedClientDelegate);
        Map<String, String> res = new HashMap<>();

        PowerMockito.doAnswer(inv -> {
            Set<String> keys = inv.getArgument(0);
            for (String key : keys) {
                var s3PathComponents = getS3ObjectPathComponents(key);
                var s3TypeEnum = s3PathComponents.getLeft();
                var keyRelative = s3PathComponents.getMiddle();
                var versionId = LATEST_VERSION_GUID.equals(s3PathComponents.getRight()) ? null : s3PathComponents.getRight();
                JsonObject object = s3Client.getModeledObject(s3TypeEnum, keyRelative, S3Options.builder().withVersionId(versionId).build())
                        .switchIfEmpty(Maybe.just(new JsonObject()))
                        .blockingGet();
                res.put(key, object.toString());
            }
            return Single.just(res);
        }).when(memcachedClientDelegateMock).getWithLoad(anySet(), any(DataLoader.class), any(ContextLogger.class));

        memcachedClientRx = MemcachedClientRxImpl.getMemcacheClientRx(
                contextLogger,
                ModuleContext.builder().build(),
                memcachedClientDelegateMock,
                DnpHeaderDataAdapter.from(eventHeadersMock),
                clientSchemaManager,
                wvAccessControls);

        unauthorizedMemcachedClientRx = PowerMockito.spy(memcachedClientRx);
        PowerMockito.doAnswer(inv -> {
            String primaryKey = inv.getArgument(0);
            throw new AccessDeniedException("User doesn't have permission for doc:" + primaryKey);
        }).when((BaseMemcachedClient) unauthorizedMemcachedClientRx, "validateAccessControl", anyString(), any(RequestAccessControl.class), any(Map.class));

        unreachableMemcachedClientRx = PowerMockito.spy(memcachedClientRx);
        PowerMockito.doAnswer(inv -> {
            return Single.error(new CacheException(CacheException.Code.SERVER_UNREACHABLE, "server not reachable"));
        }).when((MemcachedClientRxImpl) unreachableMemcachedClientRx, "getWithLoader", anySet(), any(DataLoader.class), any(ContextLogger.class), any(RequestAccessControl.Builder.class));

        moduleContext.getConfigMap().put("enableS3DataCache", true);
        moduleContext.getConfigMap().put("enableTLDBDataCacheTestMode", true);
        moduleContext.getConfigMap().put("cacheMaxValueSize", 5242880);
        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        cacheCfg = WvCacheConfig.builder().from(config).build();

        s3ClientRx = getS3Client(false, false, false, cacheCfg);
        unauthorizedS3ClientRx = getS3Client(false, true, false, cacheCfg);

        s3ClientRxWithCache = getS3Client(true, false, false, cacheCfg);
        unauthorizedS3ClientRxWithCache = getS3Client(true, true, false, cacheCfg);
        s3ClientRxWithUnreachableCache = getS3Client(true, false, true, cacheCfg);

        s3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);
        s3ClientRxWithCacheUnderTest = PowerMockito.spy(s3ClientRxWithCache);

        unauthorizedS3ClientRxWithCacheUnderTest = PowerMockito.spy(unauthorizedS3ClientRxWithCache);
        s3ClientRxWithUnreachableCacheUnderTest = PowerMockito.spy(s3ClientRxWithUnreachableCache);

        mockGetLatestCustomizationFromRedis(s3ClientRxUnderTest, schemas);
        mockGetLatestCustomizationFromRedis(s3ClientRxWithCacheUnderTest, schemas);
        mockGetLatestCustomizationFromRedis(unauthorizedS3ClientRxWithCacheUnderTest, schemas);
        mockGetLatestCustomizationFromRedis(s3ClientRxWithUnreachableCacheUnderTest, schemas);
    }

    @Test
    public void testCopyObjectUnversionedBucketFileContentAndMetadata() {
        S3TypeEnum sourceType = S3TypeEnum.DYNAMIC;
        S3TypeEnum destinationType = S3TypeEnum.DYNAMIC;
        String sourceKeyRelative = "TEST-DATA/unmodeledObject/Object1";
        String destinationKeyRelative = "TEST-DATA/unmodeledObject/copiedTo/Object2";
        byte[] unModeledObjectBytes = getTestUnmodeledObject();


        //1. Put the object to S3 first:
        s3ClientRxUnderTest
                .putUnmodeledObjectAsBytes(sourceType,
                        sourceKeyRelative,
                        unModeledObjectBytes)
                .flatMap(putUnModeledObjectResponse ->
                        //2. Copy object from source to destination.
                        s3ClientRxUnderTest
                        .copyObject(sourceType, sourceKeyRelative,
                        destinationType, destinationKeyRelative))
                .flatMap(copyResponse ->
                        //3. Get the object from the destination now.
                        s3ClientRxUnderTest
                        .getUnmodeledObjectAsBytes(destinationType, destinationKeyRelative)
                        .toSingle())
                .flatMap(unModeledObjectResponse -> {
                    //4. Test if the copied destination object and the source object is the same.
                    assertArrayEquals(unModeledObjectBytes, unModeledObjectResponse);
                    return Single.just(unModeledObjectResponse);})
                .flatMap(s -> s3ClientRxUnderTest
                        .getMetadata(destinationType,
                                destinationKeyRelative)
                        .toSingle())
                .map(destinationMetadata ->
                        //5. Ensure the source file and destination file metadata matches exactly.
                        s3ClientRxUnderTest
                        .getMetadata(sourceType, sourceKeyRelative)
                        .map(sourceMetadata -> {
                            assertEquals(sourceMetadata.size(), destinationMetadata.size());
                            for (Map.Entry<String, String> sourceEntry : sourceMetadata.entrySet()) {
                                assertTrue(destinationMetadata.containsKey(sourceEntry.getKey()));
                                assertEquals(destinationMetadata.get(sourceEntry.getKey()),
                                        sourceEntry.getValue());
                            }
                            return sourceMetadata;
                        })).blockingGet();
    }

    @Test
    public void testCopyObjectVersionedBucketForFileContentAndMetadataWhenVersionIdNotSpecified() {
        S3TypeEnum sourceType = S3TypeEnum.STATIC;
        S3TypeEnum destinationType = S3TypeEnum.STATIC;
        String sourceKeyRelative = "TEST-DATA/unmodeledObject/Object1";
        String destinationKeyRelative = "TEST-DATA/unmodeledObject/copiedTo/Object2";
        byte[] unModeledObjectBytes = getTestUnmodeledObject();


        //1. Put the object to S3 first:
        s3ClientRxUnderTest
                .putUnmodeledObjectAsBytes(sourceType,
                        sourceKeyRelative,
                        unModeledObjectBytes)
                .flatMap(putUnModeledObjectResponse ->
                        //2. Copy object from source to destination.
                        s3ClientRxUnderTest
                                .copyObject(sourceType, sourceKeyRelative,
                                        destinationType, destinationKeyRelative))
                .flatMap(copyResponse ->
                        //3. Get the object from the destination now.
                        s3ClientRxUnderTest
                                .getUnmodeledObjectAsBytes(destinationType, destinationKeyRelative)
                                .toSingle())
                .flatMap(unModeledObjectResponse -> {
                    //4. Test if the copied destination object and the source object is the same.
                    assertArrayEquals(unModeledObjectBytes, unModeledObjectResponse);
                    return Single.just(unModeledObjectResponse);})
                .flatMap(s -> s3ClientRxUnderTest
                        .getMetadata(destinationType,
                                destinationKeyRelative)
                        .toSingle())
                .map(destinationMetadata ->
                        //5. Ensure the source file and destination file metadata matches exactly.
                        s3ClientRxUnderTest
                                .getMetadata(sourceType, sourceKeyRelative)
                                .map(sourceMetadata -> {
                                    assertEquals(sourceMetadata.size(), destinationMetadata.size());
                                    for (Map.Entry<String, String> sourceEntry : sourceMetadata.entrySet()) {
                                        assertTrue(destinationMetadata.containsKey(sourceEntry.getKey()));
                                        assertEquals(destinationMetadata.get(sourceEntry.getKey()),
                                                sourceEntry.getValue());
                                    }
                                    return sourceMetadata;
                                })).blockingGet();
    }

    @Test
    public void testCopyObjectFromVersionedBucketToUnversionedBucket() {
        S3TypeEnum sourceType = S3TypeEnum.STATIC;
        S3TypeEnum destinationType = S3TypeEnum.DYNAMIC;
        String sourceKeyRelative = "TEST-DATA/unmodeledObject/Object3";
        String destinationKeyRelative = "TEST-DATA/unmodeledObject/copiedTo/Object4";
        byte[] unModeledObjectBytes1 = getTestUnmodeledObject();
        byte[] unModeledObjectBytes2 = getTestUnmodeledObject2();
        AtomicReference<String> firstVersionId = new AtomicReference<>();

        //1. Put the object to S3 (Version 1):
        s3ClientRxUnderTest
                .putUnmodeledObjectAsBytes(sourceType,
                        sourceKeyRelative,
                        unModeledObjectBytes1)
                .flatMap(putUnmodeledObjectResponse -> {
                    firstVersionId.set(putUnmodeledObjectResponse.versionId());
                    //1. Put the object to S3 (Version 2):
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(sourceType,
                            sourceKeyRelative,
                            unModeledObjectBytes2);
                })
                .flatMap(putUnModeledObjectResponse ->
                        //2. Copy Version 1 from source to destination.
                        s3ClientRxUnderTest
                                .copyObject(sourceType, sourceKeyRelative,
                                        destinationType, destinationKeyRelative,
                                        S3Options.builder()
                                                .withVersionId(firstVersionId.get())
                                                .build()))
                .flatMap(copyResponse ->
                        //3. Get the object from the destination now.
                        s3ClientRxUnderTest
                                .getUnmodeledObjectAsBytes(destinationType, destinationKeyRelative)
                                .toSingle())
                .flatMap(unModeledObjectResponse -> {
                    //4. Test if the copied destination object and the source object is the same.
                    assertArrayEquals(unModeledObjectBytes1, unModeledObjectResponse);
                    return Single.just(unModeledObjectResponse);})
                .flatMap(s -> s3ClientRxUnderTest
                        .getMetadata(destinationType,
                                destinationKeyRelative)
                        .toSingle())
                .map(destinationMetadata ->
                        //5. Ensure the source file and destination file metadata matches exactly.
                        s3ClientRxUnderTest
                                .getMetadata(sourceType, sourceKeyRelative,
                                        S3Options.builder()
                                                .withVersionId(firstVersionId.get())
                                                .build())
                                .map(sourceMetadata -> {
                                    assertEquals(sourceMetadata.size(),
                                            destinationMetadata.size());
                                    for (Map.Entry<String, String> sourceEntry : sourceMetadata.entrySet()) {
                                        assertTrue(destinationMetadata
                                                .containsKey(sourceEntry.getKey()));
                                        assertEquals(destinationMetadata
                                                        .get(sourceEntry.getKey()),
                                                sourceEntry.getValue());
                                    }
                                    return sourceMetadata;
                                })).blockingGet();
    }

    @Test
    public void testCopyFromOldPathAndWriteToNewPath() {
        S3TypeEnum sourceType = S3TypeEnum.DYNAMIC;
        String sourceBucketName = "devkubvir-devtest03-dnp-dynamic";
        String destinationBucketName = "devkubvir-devtest03-dnp-static";

        S3TypeEnum destinationType = S3TypeEnum.STATIC;
        String sourceKeyRelative = "TEST-DATA/unmodeledObject/ARandomObject";
        String destinationKeyRelative = "TEST-DATA/unmodeledObject/ARandomObject";
        String unmodeledObjectAsString = getTestUnmodeledObjectAsString();


        //1. Put the object to S3 first:
        putUnmodeledObjectOnOldPath(sourceBucketName,
                sourceKeyRelative,
                unmodeledObjectAsString);

        //2. Copy object from source to destination.
        s3ClientRxUnderTest
                .copyObject(sourceType, sourceKeyRelative,
                        destinationType, destinationKeyRelative)
                .flatMap(copyResponse ->
                        //3. Get the object from the destination now.
                        Single.just(getUnmodeledObjectFromNewPath(destinationBucketName, destinationType, destinationKeyRelative)))
                .flatMap(unModeledObjectResponse -> {
                    //4. Test if the copied destination object and the source object is the same.
                    assertArrayEquals(unmodeledObjectAsString.getBytes(), unModeledObjectResponse);
                    return Single.just(unModeledObjectResponse);
                })
                .flatMap(s -> s3ClientRxUnderTest
                        .getMetadata(destinationType,
                                destinationKeyRelative)
                        .toSingle())
                .map(destinationMetadata ->
                        //5. Ensure the source file and destination file metadata matches exactly.
                        s3ClientRxUnderTest
                                .getMetadata(sourceType, sourceKeyRelative)
                                .map(sourceMetadata -> {
                                    assertEquals(sourceMetadata.size(), destinationMetadata.size());
                                    for (Map.Entry<String, String> sourceEntry : sourceMetadata.entrySet()) {
                                        assertTrue(destinationMetadata.containsKey(sourceEntry.getKey()));
                                        assertEquals(destinationMetadata.get(sourceEntry.getKey()),
                                                sourceEntry.getValue());
                                    }
                                    return sourceMetadata;
                                })).blockingGet();
    }

    @Test
    public void testPutTagsForS3UnModeledObjectWithoutVersioning() {
        S3TypeEnum sourceType = S3TypeEnum.STATIC;
        String sourceKeyRelative = "TEST-DATA/unmodeledObject/Object1";

        //1. Put the object to S3 first:
        s3ClientRxUnderTest
                .putUnmodeledObjectAsBytes(sourceType,
                        sourceKeyRelative,
                        getTestUnmodeledObject())
                .flatMap(s -> {
                    return s3ClientRxUnderTest
                            .putTags(sourceType,
                                    sourceKeyRelative,
                                    new JsonObject().put("staged", "object"),
                                    null);
                })
                .flatMap(putTagsResponse -> {

                    return s3ClientRxUnderTest.getTags(sourceType,
                                        sourceKeyRelative, null)
                                .toSingle();
                })
                .map(tags -> {
                    Assert.assertEquals(Set.of(Map.entry("staged", "object")),
                            tags.entrySet());
                    return tags;
                }).blockingGet();
    }

    @Test
    public void testPutTagsForS3UnModeledObjectWithVersioning() {
        S3TypeEnum sourceType = S3TypeEnum.STATIC;
        String sourceKeyRelative = "TEST-DATA/unmodeledObject/Object200";

        AtomicReference<String> versionNumber1 = new AtomicReference<>("");
        AtomicReference<String> versionNumber2 = new AtomicReference<>("");
        //1. Put the object to S3 first:
        //persist first object.
        s3ClientRxUnderTest
                .putUnmodeledObjectAsBytes(sourceType,
                        sourceKeyRelative,
                        getTestUnmodeledObject())
                .flatMap(s -> {
                    versionNumber1.set(s.versionId());
                    //persist tag for version 1.
                    return s3ClientRxUnderTest
                            .putTags(sourceType,
                                    sourceKeyRelative,
                                    new JsonObject().put("staged-version1", "object-version1"),
                                    S3Options.builder().withVersionId(s.versionId()).build());
                })
                .flatMap(putTags1 -> {
                    //persist object version 2.
                    return s3ClientRxUnderTest
                            .updateUnmodeledObjectAsBytes(sourceType,
                                    sourceKeyRelative,
                                    getTestUnmodeledObject2());
                })
                .flatMap(s -> {
                    versionNumber2.set(s.versionId());
                    //persist tags for version 2.
                    return s3ClientRxUnderTest
                            .putTags(sourceType,
                                    sourceKeyRelative,
                                    new JsonObject().put("staged-version2", "object-version2"),
                                    S3Options.builder().withVersionId(s.versionId()).build())
                            .map(putTags -> s);
                })
                .flatMap(putObjectResponse -> {
                    //get tags for version 1.
                    return s3ClientRxUnderTest.getTags(sourceType,
                                    sourceKeyRelative, S3Options
                                            .builder()
                                            .withVersionId(versionNumber1.get())
                                            .build())
                            .toSingle();
                })
                .map(tags -> {
                    //verify the tags for version 1 match.
                    Assert.assertEquals(Set.of(Map.entry("staged-version1", "object-version1")),
                            tags.entrySet());
                    return tags;
                }).blockingGet();
    }
    
    /**
     * To put unmodeled s3 object on old path (without ownerId) for testing purpose
     *
     * @param bucket : S3 bucket to be used
     * @param keyRelative : S3 relative key
     */
    private void putUnmodeledObjectOnOldPath(String bucket, String keyRelative, String data) {
        String fullKey = String.join("/",
                S3TypeEnum.DYNAMIC.toString().toLowerCase(),
                dataspace,
                appName,
                keyRelative
        );

        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .contentLength((long) data.getBytes().length)
                .contentEncoding("application/octet-stream");

        try {
            // build and execute the request
            PutObjectRequest request = builderRequest.build();
            PutObjectResponse putObjectResponse = awsAsyncS3Client.putObject(request,
                    AsyncRequestBody.fromBytes(data.getBytes())).get();

        } catch (Exception e) {
            Assert.fail("Failed to put tags to testObject in testGetTags");
        }
    }


    private byte[] getUnmodeledObjectFromNewPath(String bucket, S3TypeEnum typeEnum, String keyRelative) {
        String fullKey = String.join("/",
                typeEnum.toString().toLowerCase(),
                dataspace,
                appName,
                BaseS3Client.PARTITION_BY_OWNER_ID + ownerId,
                keyRelative
        );

        GetObjectRequest.Builder builderRequest = GetObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey);

        try {
            // build and execute the request
            GetObjectRequest request = builderRequest.build();
            ResponseBytes<GetObjectResponse> getObjectResponse = awsAsyncS3Client.getObject(request, AsyncResponseTransformer.toBytes()).get();
            return getObjectResponse.asByteArray();
        } catch (Exception e) {
            Assert.fail("Failed to get object from new path");
        }
        return null;
    }

    @Test
    public void testDoesObjectExist() {

        // add a test modeled json object
        String testKey = "testDoesObjectExist";
        JsonObject jsonObject = getTestModeledObject();

        AtomicReference<String> version1 = new AtomicReference<>(null);
        AtomicReference<String> version2 = new AtomicReference<>(null);

        // invoke doesObjectExist on an object that does not exist yet
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.STATIC, testKey)
                .flatMap(exists -> {
                    // should not exist
                    Assert.assertFalse(exists);
                    // now put an object -> creates v1
                    return s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject);
                })
                .flatMap(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    version1.set(putObjectResponse.versionId());
                    // now invoke doesObjectExist on v1 of the object
                    S3Options s3Options = S3Options.builder().withVersionId(version1.get()).build();
                    return s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.STATIC, testKey, s3Options);
                })
                .flatMap(exists -> {
                    // should exist
                    Assert.assertTrue(exists);
                    // now update the object -> created v2
                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject);
                })
                .flatMap(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    version2.set(putObjectResponse.versionId());
                    // now invoke doesObjectExist on v2 of the object
                    S3Options s3Options = S3Options.builder().withVersionId(version2.get()).build();
                    return s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.STATIC, testKey, s3Options);
                })
                .flatMap(exists -> {
                    // should exist
                    Assert.assertTrue(exists);
                    // now delete v2 of the object -> deletes v2
                    S3Options s3Options = S3Options.builder().withVersionId(version2.get()).build();
                    return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey, s3Options);
                })
                .flatMap(deleteObjectResponse -> {
                    Assert.assertNotNull(deleteObjectResponse);
                    Assert.assertFalse(deleteObjectResponse.deleteMarker());
                    Assert.assertNull(deleteObjectResponse.versionId());
                    // now invoke doesObjectExist on v2 of the object
                    S3Options s3Options = S3Options.builder().withVersionId(version2.get()).build();
                    return s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.STATIC, testKey, s3Options);
                })
                .flatMap(exists -> {
                    // should not exist
                    Assert.assertFalse(exists);
                    // now delete the object -> inserts a delete marker
                    return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey);
                })
                .flatMap(deleteObjectResponse -> {
                    Assert.assertNotNull(deleteObjectResponse);
                    Assert.assertNotNull(deleteObjectResponse.versionId());
                    return s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.STATIC, testKey);
                })
                .flatMap(exists -> {
                    // should not exist
                    Assert.assertFalse(exists);
                    return Single.just(exists);
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testheadObject() {

        // add a test modeled json object
        String testKey = "testheadObject";
        JsonObject jsonObject = getTestModeledObject();

        AtomicReference<String> version1 = new AtomicReference<>(null);
        AtomicReference<String> version2 = new AtomicReference<>(null);

        // invoke doesObjectExist on an object that does not exist yet
        s3ClientRxUnderTest.headObject(S3TypeEnum.STATIC, testKey)
                .switchIfEmpty(Single.just(HeadObjectResponse.builder().build()))
                .flatMap(headObjectResponse -> {
                    // should not exist
                    Assert.assertNull(headObjectResponse.eTag());
                    // now put an object -> creates v1
                    return s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject);
                })
                .flatMap(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    version1.set(putObjectResponse.versionId());
                    // now invoke doesObjectExist on v1 of the object
                    S3Options s3Options = S3Options.builder().withVersionId(version1.get()).build();
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.STATIC, testKey, s3Options)
                            .switchIfEmpty(Single.just(HeadObjectResponse.builder().build()));
                })
                .flatMap(headObjectResponse -> {
                    // should exist
                    Assert.assertNotNull(headObjectResponse.eTag());
                    // now update the object -> created v2
                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject);
                })
                .flatMap(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    version2.set(putObjectResponse.versionId());
                    // now invoke doesObjectExist on v2 of the objectåå
                    S3Options s3Options = S3Options.builder().withVersionId(version2.get()).build();
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.STATIC, testKey, s3Options)
                            .switchIfEmpty(Single.just(HeadObjectResponse.builder().build()));
                })
                .flatMap(headObjectResponse -> {
                    // should exist
                    Assert.assertNotNull(headObjectResponse.eTag());
                    // now delete v2 of the object -> deletes v2
                    S3Options s3Options = S3Options.builder().withVersionId(version2.get()).build();
                    return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey, s3Options);
                })
                .flatMap(deleteObjectResponse -> {
                    Assert.assertNotNull(deleteObjectResponse);
                    Assert.assertFalse(deleteObjectResponse.deleteMarker());
                    Assert.assertNull(deleteObjectResponse.versionId());
                    // now invoke doesObjectExist on v2 of the object
                    S3Options s3Options = S3Options.builder().withVersionId(version2.get()).build();
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.STATIC, testKey, s3Options)
                            .switchIfEmpty(Single.just(HeadObjectResponse.builder().build()));
                })
                .flatMap(headObjectResponse -> {
                    // should not exist
                    Assert.assertNull(headObjectResponse.eTag());
                    // now delete the object -> inserts a delete marker
                    return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey);
                })
                .flatMap(deleteObjectResponse -> {
                    Assert.assertNotNull(deleteObjectResponse);
                    Assert.assertNotNull(deleteObjectResponse.versionId());
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.STATIC, testKey)
                            .switchIfEmpty(Single.just(HeadObjectResponse.builder().build()));
                })
                .flatMap(headObjectResponse -> {
                    // should not exist
                    Assert.assertNull(headObjectResponse.eTag());
                    return Single.just(headObjectResponse);
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutModeledObjectAndListObjectVersions() throws Exception {

        // add a test modeled json object
        String testKey = "testPutModeledObjectAndListObjectVersions";
        JsonObject jsonObject = getTestModeledObject();

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build())
                .map(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertNotNull(response.versionId());
                    String versionId = response.versionId();
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey);
                })
                .map(listObjectVersionsResponseMaybe -> {
                    Assert.assertFalse(listObjectVersionsResponseMaybe.isEmpty().blockingGet());
                    return listObjectVersionsResponseMaybe.blockingGet();
                })
                .map(listObjectVersionsResponse -> {
                    Assert.assertNotNull(listObjectVersionsResponse);
                    Assert.assertNotNull(listObjectVersionsResponse.versions());
                    Assert.assertEquals(1, listObjectVersionsResponse.versions().size());
                    return listObjectVersionsResponse;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutUnmodeledObjectAndListObjectVersions() throws Exception {

        // add a test modeled json object
        String testKey = "testPutUnmodeledObjectAndListObjectVersions";
        byte[] bytes = getTestUnmodeledObject();

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, bytes, S3Options.builder().build())
                .map(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertNotNull(response.versionId());
                    String versionId = response.versionId();
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey);
                })
                .map(listObjectVersionsResponseMaybe -> {
                    Assert.assertFalse(listObjectVersionsResponseMaybe.isEmpty().blockingGet());
                    return listObjectVersionsResponseMaybe.blockingGet();
                })
                .map(listObjectVersionsResponse -> {
                    Assert.assertNotNull(listObjectVersionsResponse);
                    Assert.assertNotNull(listObjectVersionsResponse.versions());
                    Assert.assertEquals(1, listObjectVersionsResponse.versions().size());
                    return listObjectVersionsResponse;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutAndUpdateModeledObjectAndListObjectVersions() throws Exception {

        // add a test modeled json object
        String testKey = "testPutAndUpdateModeledObjectAndListObjectVersions";
        JsonObject jsonObject = getTestModeledObject();
        JsonObject jsonObject2 = getTestModeledObject2();

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey);
                })
                .map(listObjectVersionsResponseMaybe -> {
                    Assert.assertFalse(listObjectVersionsResponseMaybe.isEmpty().blockingGet());
                    return listObjectVersionsResponseMaybe.blockingGet();
                })
                .map(listObjectVersionsResponse -> {
                    Assert.assertNotNull(listObjectVersionsResponse);
                    Assert.assertNotNull(listObjectVersionsResponse.versions());
                    Assert.assertEquals(2, listObjectVersionsResponse.versions().size());
                    return listObjectVersionsResponse;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutAndUpdateModeledObjectAndListObjectVersionsWithVersionIdMarker() throws Exception {

        // add a test modeled json object
        String testKeyPrefix = "testPutAndUpdateModeledObjectAndListObjectVersionsWithVersionIdMarker";
        JsonObject jsonObject1 = getTestModeledObject();
        JsonObject jsonObject2 = getTestModeledObject2();

        List<String> versionIds = new ArrayList<>();

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKeyPrefix + "/1", jsonObject1, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionIds.add(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKeyPrefix + "/2", jsonObject1).blockingGet();
                })
                .map(updateObjectResponse1 -> {
                    Assert.assertNotNull(updateObjectResponse1);
                    Assert.assertNotNull(updateObjectResponse1.versionId());
                    versionIds.add(updateObjectResponse1.versionId());
                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKeyPrefix + "/1", jsonObject2).blockingGet();
                })
                .map(updateObjectResponse2 -> {
                    Assert.assertNotNull(updateObjectResponse2);
                    Assert.assertNotNull(updateObjectResponse2.versionId());
                    versionIds.add(updateObjectResponse2.versionId());
                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKeyPrefix + "/2", jsonObject2).blockingGet();
                })
                .map(updateObjectResponse3 -> {
                    Assert.assertNotNull(updateObjectResponse3);
                    Assert.assertNotNull(updateObjectResponse3.versionId());
                    versionIds.add(updateObjectResponse3.versionId());
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKeyPrefix + "/1");
                })
                .map(listObjectVersionsResponseMaybe -> {
                    Assert.assertFalse(listObjectVersionsResponseMaybe.isEmpty().blockingGet());
                    return listObjectVersionsResponseMaybe.blockingGet();
                })
                .map(listObjectVersionsResponse -> {
                    Assert.assertNotNull(listObjectVersionsResponse);
                    Assert.assertNotNull(listObjectVersionsResponse.versions());
                    Assert.assertEquals(2, listObjectVersionsResponse.versions().size());
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKeyPrefix + "/2");
                })
                .map(listObjectVersionsResponseMaybe -> {
                    Assert.assertFalse(listObjectVersionsResponseMaybe.isEmpty().blockingGet());
                    return listObjectVersionsResponseMaybe.blockingGet();
                })
                .map(listObjectVersionsResponse -> {
                    Assert.assertNotNull(listObjectVersionsResponse);
                    Assert.assertNotNull(listObjectVersionsResponse.versions());
                    Assert.assertEquals(2, listObjectVersionsResponse.versions().size());
                    return listObjectVersionsResponse;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutAndUpdateModeledObjectAndGetMetadata() throws Exception {

        // add a test modeled json object
        String testKey = "testPutAndUpdateModeledObjectAndGetMetadata";
        JsonObject jsonObject = getTestModeledObject();
        JsonObject jsonObjectV2 = getTestModeledObjectV2();

        AtomicReference<String> versionId1 = new AtomicReference<>(null);
        AtomicReference<String> versionId2 = new AtomicReference<>(null);

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObjectV2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    versionId2.set(updateObjectResponse.versionId());
                    S3Options s3Options1 = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxUnderTest.getMetadata(S3TypeEnum.STATIC, testKey, s3Options1).blockingGet();
                })
                .map(getMetadataResponse1 -> {
                    Assert.assertNotNull(getMetadataResponse1);
                    Assert.assertTrue(getMetadataResponse1.containsKey("schemaId"));
                    Assert.assertTrue(getMetadataResponse1.containsKey("schemaVersion"));
                    Assert.assertEquals("1", getMetadataResponse1.get("schemaVersion"));
                    S3Options s3Options2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxUnderTest.getMetadata(S3TypeEnum.STATIC, testKey, s3Options2).blockingGet();
                })
                .map(getMetadataResponse2 -> {
                    Assert.assertNotNull(getMetadataResponse2);
                    Assert.assertTrue(getMetadataResponse2.containsKey("schemaId"));
                    Assert.assertTrue(getMetadataResponse2.containsKey("schemaVersion"));
                    Assert.assertEquals("2", getMetadataResponse2.get("schemaVersion"));
                    return getMetadataResponse2;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }


    @Test
    public void testPutAndUpdateUnmodeledObjectAndGetMetadata() throws Exception {

        // add a test modeled json object
        String testKey = "testPutAndUpdateUnmodeledObjectAndGetMetadata";
        byte[] object1 = getTestUnmodeledObject();
        byte[] object2 = getTestUnmodeledObject2();

        Map<String, String> metadata1 = new HashMap<>();
        metadata1.put("key1", "val1");

        Map<String, String> metadata2 = new HashMap<>();
        metadata2.put("key2", "val2");

        S3Options s3OptionsWithMetadata1 = S3Options.builder().withMetadataForUnmodeledObject(metadata1).build();
        S3Options s3OptionsWithMetadata2 = S3Options.builder().withMetadataForUnmodeledObject(metadata2).build();

        AtomicReference<String> versionId1 = new AtomicReference<>(null);
        AtomicReference<String> versionId2 = new AtomicReference<>(null);

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object1, s3OptionsWithMetadata1)
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object2, s3OptionsWithMetadata2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    versionId2.set(updateObjectResponse.versionId());
                    S3Options s3Options1 = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxUnderTest.getMetadata(S3TypeEnum.STATIC, testKey, s3Options1).blockingGet();
                })
                .map(getMetadataResponse1 -> {
                    Assert.assertNotNull(getMetadataResponse1);
                    Assert.assertEquals(metadata1, getMetadataResponse1);
                    Assert.assertNotEquals(metadata2, getMetadataResponse1);
                    S3Options s3Options2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxUnderTest.getMetadata(S3TypeEnum.STATIC, testKey, s3Options2).blockingGet();
                })
                .map(getMetadataResponse2 -> {
                    Assert.assertNotNull(getMetadataResponse2);
                    Assert.assertEquals(metadata2, getMetadataResponse2);
                    Assert.assertNotEquals(metadata1, getMetadataResponse2);
                    return getMetadataResponse2;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutAndUpdateAndGetModeledObject() throws Exception {

        // add a test modeled json object
        String testKey = "testPutAndUpdateAndGetModeledObject";
        JsonObject jsonObject = getTestModeledObject();
        JsonObject jsonObjectV2 = getTestModeledObjectV2();

        AtomicReference<String> versionId1 = new AtomicReference<>(null);
        AtomicReference<String> versionId2 = new AtomicReference<>(null);

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObjectV2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    versionId2.set(updateObjectResponse.versionId());
                    S3Options s3Options1 = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3Options1).blockingGet();
                })
                .map(getObjectResponse1 -> {
                    Assert.assertNotNull(getObjectResponse1);
                    Assert.assertNotNull(getObjectResponse1.getMap());
                    Assert.assertTrue(compareModeledObjects(jsonObject, getObjectResponse1, true));
                    Assert.assertFalse(compareModeledObjects(jsonObjectV2, getObjectResponse1, true));
                    S3Options s3Options2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3Options2).blockingGet();
                })
                .map(getObjectResponse2 -> {
                    Assert.assertNotNull(getObjectResponse2);
                    Assert.assertNotNull(getObjectResponse2.getMap());
                    Assert.assertTrue(compareModeledObjects(jsonObjectV2, getObjectResponse2, true));
                    Assert.assertFalse(compareModeledObjects(jsonObject, getObjectResponse2, true));
                    return getObjectResponse2;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }


    @Test
    public void testPutAndGetModeledObjectNoVersionIdWithCacheFallbackLogic() {

        // add a test modeled json object
        String testKey = "testPutAndGetModeledObjectNoVersionIdWithCacheFallbackLogic";
        JsonObject jsonObject = getTestModeledObject();

        s3ClientRxWithUnreachableCacheUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    return s3ClientRxWithUnreachableCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());
                    // should be from S3 and not from cache
                    Assert.assertTrue(getObjectFromCache.getLong("lastUpdatedDateTime").toString().startsWith("1"));
                    PowerMockito.doAnswer(inv -> {
                        return Single.error(new CacheException(CacheException.Code.SERVER_UNREACHABLE, "server not reachable"));
                    }).when((MemcachedClientRxImpl) unreachableMemcachedClientRx, "getWithLoader", anySet(), any(DataLoader.class), any(ContextLogger.class));
                    return s3ClientRxWithUnreachableCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());
                    // should be from S3 and not from cache
                    Assert.assertTrue(getObjectFromCache.getLong("lastUpdatedDateTime").toString().startsWith("1"));
                    PowerMockito.doAnswer(inv -> {
                        return Single.error(new CacheException(CacheException.Code.SERVER_BUSY, "server busy"));
                    }).when((MemcachedClientRxImpl) unreachableMemcachedClientRx, "getWithLoader", anySet(), any(DataLoader.class), any(ContextLogger.class));
                    return s3ClientRxWithUnreachableCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());
                    // should be from S3 and not from cache
                    Assert.assertTrue(getObjectFromCache.getLong("lastUpdatedDateTime").toString().startsWith("1"));
                    PowerMockito.doAnswer(inv -> {
                        return Single.error(new CacheException(CacheException.Code.SERVER_OTHERS, "server others"));
                    }).when((MemcachedClientRxImpl) unreachableMemcachedClientRx, "getWithLoader", anySet(), any(DataLoader.class), any(ContextLogger.class));
                    return s3ClientRxWithUnreachableCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());
                    // should be from S3 and not from cache
                    Assert.assertTrue(getObjectFromCache.getLong("lastUpdatedDateTime").toString().startsWith("1"));
                    PowerMockito.doAnswer(inv -> {
                        return Single.error(new CacheException(CacheException.Code.UNKNOWN, "unknown"));
                    }).when((MemcachedClientRxImpl) unreachableMemcachedClientRx, "getWithLoader", anySet(), any(DataLoader.class), any(ContextLogger.class));
                    return s3ClientRxWithUnreachableCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());
                    // should be from S3 and not from cache
                    Assert.assertTrue(getObjectFromCache.getLong("lastUpdatedDateTime").toString().startsWith("1"));
                    return getObjectFromCache;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutAndGetModeledObjectNoVersionIdWithCache() throws Exception {

        // add a test modeled json object
        String testKey = "testPutAndGetModeledObjectNoVersionIdWithCache";
        JsonObject jsonObject = getTestModeledObject();
        JsonObject jsonObjectV2 = getTestModeledObjectV2();

        s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build())
                .defaultIfEmpty(new JsonObject())
                .map(json -> {
                    Assert.assertTrue(json.isEmpty());
                    return s3ClientRxWithCacheUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build()).blockingGet();
                })
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromS3 -> {
                    Assert.assertNotNull(getObjectFromS3);
                    Assert.assertNotNull(getObjectFromS3.getMap());
                    Assert.assertEquals(jsonObject.getMap(), getObjectFromS3.getMap());
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());
                    var timestampToMatchCacheReturn = Long.valueOf(StringUtils.replace(
                            jsonObject.getMap().get("lastUpdatedDateTime").toString(), "1", "2", 1));
                    JsonObject jsonObject_1 = getTestModeledObject();
                    jsonObject_1.getMap().put("lastUpdatedDateTime", timestampToMatchCacheReturn);
                    Assert.assertEquals(jsonObject_1.getMap(), getObjectFromCache.getMap());
                    return s3ClientRxWithCacheUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObjectV2).blockingGet();
                })
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromS3 -> {
                    Assert.assertNotNull(getObjectFromS3);
                    Assert.assertNotNull(getObjectFromS3.getMap());
                    Assert.assertEquals(jsonObjectV2.getMap(), getObjectFromS3.getMap());
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());
                    var timestampToMatchCacheReturn = Long.valueOf(StringUtils.replace(
                            jsonObject.getMap().get("lastUpdatedDateTime").toString(), "1", "2", 1));
                    JsonObject jsonObjectV2_1 = getTestModeledObjectV2();
                    jsonObjectV2_1.getMap().put("lastUpdatedDateTime", timestampToMatchCacheReturn);
                    Assert.assertEquals(jsonObjectV2_1.getMap(), getObjectFromCache.getMap());
                    return getObjectFromCache;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    /**
     * Test loading data from cache. When data is loading from the cache and test mode is set,
     * The first digit of the timestamp is changed from `1` to `2`
     */
    @Test
    public void testPutAndUpdateAndGetAndDeleteModeledObjectWithCache() {

        // add a test modeled json object
        String testKey = "testPutAndUpdateAndGetModeledObjectWithCache";
        JsonObject jsonObject = getTestModeledObject();
        JsonObject jsonObjectV2 = getTestModeledObjectV2();

        AtomicReference<String> versionId1 = new AtomicReference<>(null);
        AtomicReference<String> versionId2 = new AtomicReference<>(null);

        s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build())
                .defaultIfEmpty(new JsonObject())
                .map(json -> {
                    Assert.assertTrue(json.isEmpty());
                    return s3ClientRxWithCacheUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build()).blockingGet();
                })
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    S3Options s3Options1 = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3Options1).blockingGet();
                })
                .map(getObjectFromS3Version1 -> {
                    Assert.assertNotNull(getObjectFromS3Version1);
                    Assert.assertNotNull(getObjectFromS3Version1.getMap());
                    Assert.assertEquals(jsonObject.getMap(), getObjectFromS3Version1.getMap());
                    S3Options s3Options1 = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3Options1).blockingGet();
                })
                .map(getObjectFromCacheVersion1 -> {
                    Assert.assertNotNull(getObjectFromCacheVersion1);
                    Assert.assertNotNull(getObjectFromCacheVersion1.getMap());
                    var timestampToMatchCacheReturn = Long.valueOf(StringUtils.replace(
                            jsonObject.getMap().get("lastUpdatedDateTime").toString(), "1", "2", 1));
                    JsonObject jsonObject1 = getTestModeledObject();
                    jsonObject1.getMap().put("lastUpdatedDateTime", timestampToMatchCacheReturn);
                    Assert.assertEquals(jsonObject1.getMap(), getObjectFromCacheVersion1.getMap());
                    return s3ClientRxWithCacheUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObjectV2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    versionId2.set(updateObjectResponse.versionId());
                    S3Options s3Options2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3Options2).blockingGet();
                })
                .map(getObjectFromS3Version2 -> {
                    Assert.assertNotNull(getObjectFromS3Version2);
                    Assert.assertNotNull(getObjectFromS3Version2.getMap());
                    Assert.assertEquals(jsonObjectV2.getMap(), getObjectFromS3Version2.getMap());
                    S3Options s3Options2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3Options2).blockingGet();
                })
                .map(getObjectFromCacheVersion2 -> {
                    Assert.assertNotNull(getObjectFromCacheVersion2);
                    Assert.assertNotNull(getObjectFromCacheVersion2.getMap());
                    var timestampToMatchCacheReturn = Long.valueOf(StringUtils.replace(
                            jsonObjectV2.getMap().get("lastUpdatedDateTime").toString(), "1", "2", 1));
                    JsonObject jsonObject1 = getTestModeledObjectV2();
                    jsonObject1.getMap().put("lastUpdatedDateTime", timestampToMatchCacheReturn);
                    Assert.assertEquals(jsonObject1.getMap(), getObjectFromCacheVersion2.getMap());
                    S3Options s3Options2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxWithCacheUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey, s3Options2).blockingGet();
                })
                .map(deleteObjectResponse -> {
                    Assert.assertNotNull(deleteObjectResponse);
                    S3Options s3Options2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3Options2)
                            .defaultIfEmpty(new JsonObject())
                            .doOnSuccess(json -> {
                                Assert.assertFalse(json.isEmpty());
                            });
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    /**
     * Test loading data from cache. When data is loading from the cache and test mode is set,
     * The first digit of the timestamp is changed from `1` to `2`
     */
    @Test
    public void testDeleteNonExistingObjectWithCache() {
        // add a test modeled json object
        String testKey = "testDeleteNonExistingObjectWithCache";
        JsonObject jsonObject = getTestModeledObject();

        s3ClientRxWithCacheUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey, S3Options.builder().build())
                .test().awaitCount(1).assertError(NotFoundException.class);
    }

    /**
     * Test loading data from cache. When data is loading from the cache and test mode is set,
     * The first digit of the timestamp is changed from `1` to `2`
     */
    @Test
    public void testPutAndDeleteAndGetModeledObjectNoVersionIdWithCache() {

        // add a test modeled json object
        String testKey = "testPutAndDeleteAndGetModeledObjectWithCache";
        JsonObject jsonObject = getTestModeledObject();


        s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build())
                .defaultIfEmpty(new JsonObject())
                .map(json -> {
                    Assert.assertTrue(json.isEmpty());
                    return s3ClientRxWithCacheUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build()).blockingGet();
                })
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromS3 -> {
                    Assert.assertNotNull(getObjectFromS3);
                    Assert.assertNotNull(getObjectFromS3.getMap());
                    Assert.assertEquals(jsonObject.getMap(), getObjectFromS3.getMap());
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());
                    var timestampToMatchCacheReturn = Long.valueOf(StringUtils.replace(
                            jsonObject.getMap().get("lastUpdatedDateTime").toString(), "1", "2", 1));
                    JsonObject jsonObject1 = getTestModeledObject();
                    jsonObject1.getMap().put("lastUpdatedDateTime", timestampToMatchCacheReturn);
                    Assert.assertEquals(jsonObject1.getMap(), getObjectFromCache.getMap());
                    return s3ClientRxWithCacheUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(deleteObjectResponse -> {
                    Assert.assertNotNull(deleteObjectResponse);
                    var deleteMarkerVersionId = deleteObjectResponse.versionId();
                    Assert.assertNotNull(deleteMarkerVersionId);
                    s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build())
                            .defaultIfEmpty(new JsonObject())
                            .doOnSuccess(json -> {
                                Assert.assertTrue(json.isEmpty());
                            });
                    return deleteMarkerVersionId;
                })
                .map(deleteMarkerVersionId -> {
                    // restore the object by deleting the delete marker
                    S3Options deleteMarkerS3Options = S3Options.builder().withVersionId(deleteMarkerVersionId).build();
                    return s3ClientRxWithCacheUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey, deleteMarkerS3Options).blockingGet();
                })
                .map(deleteDeleteMarkerResponse -> {
                    // perform get against the restored object, the data should be coming from s3 directly
                    Assert.assertNotNull(deleteDeleteMarkerResponse);
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromS3Version1 -> {
                    Assert.assertNotNull(getObjectFromS3Version1);
                    Assert.assertNotNull(getObjectFromS3Version1.getMap());
                    Assert.assertEquals(jsonObject.getMap(), getObjectFromS3Version1.getMap());
                    return getObjectFromS3Version1;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    /**
     * When the key is larger than the key max size, the object is loaded directly from s3
     */
    @Test
    public void testObjectWithLargeKeyLoadedFromS3() {

        // set the key length to exceed max key size. Here the testKey length can just be equal to the max key, since we prepend bucket to it
        String testKey = RandomStringUtils.randomAlphabetic(MemCacheKey.MAX_KEY_STRING_LEN);
        JsonObject jsonObject = getTestModeledObject();

        testObjectFetchedDirectlyFromS3(s3ClientRxWithCacheUnderTest, testKey, jsonObject);
    }

    /**
     * When the object is larger than the value max size, the object is loaded directly from s3
     */
    @Test
    public void testPutAndUpdateAndGetModeledObjectWithAccessControls() throws Exception {

        // add a test modeled json object
        String testKey1 = "testPutAndUpdateAndGetModeledObjectWithAccessControls_1";
        JsonObject jsonObject = getTestModeledObject();

        // has access
        s3ClientRxWithCacheUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey1, jsonObject)
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    // try to get with versionId
                    S3Options s3Options = S3Options.builder().withVersionId(putObjectResponse.versionId()).build();
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey1, s3Options).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());

                    // try to get without versionId
                    return s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey1).blockingGet();
                })
                .map(getObjectFromCache -> {
                    Assert.assertNotNull(getObjectFromCache);
                    Assert.assertNotNull(getObjectFromCache.getMap());
                    return getObjectFromCache;
                })
                .doOnSuccess(entries -> {
                    System.out.println(entries);
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();

        // has no access
        String testKey2 = "testPutAndUpdateAndGetModeledObjectWithAccessControls_2";
        unauthorizedS3ClientRxWithCacheUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey2, jsonObject, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    // try to get with versionId
                    S3Options s3Options = S3Options.builder().withVersionId(putObjectResponse.versionId()).build();
                    return unauthorizedS3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey2, s3Options);
                })
                .map(jsonObjectMaybe -> {
                    jsonObjectMaybe
                            .isEmpty()
                            .map(isEmpty -> {
                                Assert.assertTrue(isEmpty);
                                return isEmpty;
                            })
                            .doOnError(throwable -> {
                                throwable.printStackTrace();
                                Assert.fail("Should not have failed");
                            }).blockingGet();

                    // try to get without versionId
                    return unauthorizedS3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey2);
                })
                .map(jsonObjectMaybe -> {
                    return jsonObjectMaybe
                            .isEmpty()
                            .map(isEmpty -> {
                                Assert.assertTrue(isEmpty);
                                return isEmpty;
                            })
                            .doOnError(throwable -> {
                                throwable.printStackTrace();
                                Assert.fail("Should not have failed");
                            }).blockingGet();
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testGetLargeModeledObjectLoadedFromS3() throws Exception {

        // Set the max size to a very small size
        moduleContext.getConfigMap().put("enableS3DataCache", true);
        moduleContext.getConfigMap().put("enableTLDBDataCacheTestMode", true);
        moduleContext.getConfigMap().put("cacheMaxValueSize", 100);
        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        var cacheCfg = WvCacheConfig.builder().from(config).build();

        var s3ClientRx = getS3Client(true, false, false, cacheCfg);
        var s3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);
        mockGetLatestCustomizationFromRedis(s3ClientRxUnderTest, schemas);

        // add a test modeled json object
        String testKey = "testGetLargeModeledObjectLoadedFromS3";
        JsonObject jsonObject = getTestModeledObject();
        testObjectFetchedDirectlyFromS3(s3ClientRxUnderTest, testKey, jsonObject);

    }

    @Test
    public void testGetModeledObjectInExclusionListLoadedFromS3() throws Exception {
        // Set the max size to a very small size
        moduleContext.getConfigMap().put("enableS3DataCache", true);
        moduleContext.getConfigMap().put("enableTLDBDataCacheTestMode", true);
        moduleContext.getConfigMap().put("excludedSchemaIds", List.of("user-schema.json"));
        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        var cacheCfg = WvCacheConfig.builder().from(config).build();

        var s3ClientRx = getS3Client(true, false, false, cacheCfg);
        var s3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);
        mockGetLatestCustomizationFromRedis(s3ClientRxUnderTest, schemas);

        // add a test modeled json object
        String testKey = "testGetModeledObjectInExclusionListLoadedFromS3";
        JsonObject jsonObject = getTestModeledObject();
        testObjectFetchedDirectlyFromS3(s3ClientRxUnderTest, testKey, jsonObject);

    }

    @Test
    public void testGetModeledObjectNotFoundWithCache() {

        // add a test modeled json object
        String testKey = "testPutAndUpdateAndGetModeledObjectNotFoundWithCache";
        S3Options s3Options1 = S3Options.builder().withVersionId(BaseS3Client.LATEST_VERSION_GUID).build();

        s3ClientRxWithCacheUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3Options1)
                .defaultIfEmpty(new JsonObject())
                .map(result -> {
                    Assert.assertTrue(result.isEmpty());
                    return result;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutAndUpdateAndGetUnmodeledObject() throws Exception {

        // add a test modeled json object
        String testKey = "testPutAndUpdateAndGetUnmodeledObject";
        byte[] object1 = getTestUnmodeledObject();
        byte[] object2 = getTestUnmodeledObject2();

        AtomicReference<String> versionId1 = new AtomicReference<>(null);
        AtomicReference<String> versionId2 = new AtomicReference<>(null);

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object1, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    versionId2.set(updateObjectResponse.versionId());
                    S3Options s3Options1 = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, s3Options1).blockingGet();
                })
                .map(getObjectResponse1 -> {
                    Assert.assertNotNull(getObjectResponse1);
                    Assert.assertEquals(new String(object1), new String(getObjectResponse1));
                    Assert.assertNotEquals(new String(object2), new String(getObjectResponse1));
                    S3Options s3Options2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, s3Options2).blockingGet();
                })
                .map(getObjectResponse2 -> {
                    Assert.assertNotNull(getObjectResponse2);
                    Assert.assertEquals(new String(object2), new String(getObjectResponse2));
                    Assert.assertNotEquals(new String(object1), new String(getObjectResponse2));
                    return getObjectResponse2;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutAndUpdateAndDeleteModeledObject() throws Exception {

        // add a test modeled json object
        String testKey = "testPutAndUpdateAndDeleteModeledObject";
        JsonObject jsonObject = getTestModeledObject();
        JsonObject jsonObjectV2 = getTestModeledObjectV2();

        AtomicReference<String> versionId1 = new AtomicReference<>(null);
        AtomicReference<String> versionId2 = new AtomicReference<>(null);

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObjectV2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    versionId2.set(updateObjectResponse.versionId());
                    // delete v2
                    S3Options s3Options = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey, s3Options).blockingGet();
                })
                .map(deleteObjectRespone -> {
                    Assert.assertNotNull(deleteObjectRespone);
                    // try to get v2
                    S3Options s3OptionsV2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3OptionsV2);
                })
                .flatMapMaybe(getObjectResponse -> {
                    // v2 should be empty
                    Assert.assertTrue(getObjectResponse.isEmpty().blockingGet());
                    // try to get v1
                    S3Options s3OptionsV1 = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey, s3OptionsV1);
                })
                .map(getObjectResponse -> {
                    // v1 should not be empty
                    Assert.assertFalse(getObjectResponse.isEmpty());
                    // try to get the latest version
                    return s3ClientRxUnderTest.getModeledObject(S3TypeEnum.STATIC, testKey);
                })
                .flatMap(getObjectResponse -> {
                    // latest version should be v1 and not v2
                    Assert.assertEquals(jsonObject, getObjectResponse.blockingGet());
                    Assert.assertNotEquals(jsonObjectV2, getObjectResponse.blockingGet());
                    return Maybe.just(true);
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutAndUpdateAndDeleteUnmodeledObject() throws Exception {

        String testKey = "testPutAndUpdateAndDeleteUnmodeledObject";
        byte[] object1 = getTestUnmodeledObject();
        byte[] object2 = getTestUnmodeledObject2();

        AtomicReference<String> versionId1 = new AtomicReference<>(null);
        AtomicReference<String> versionId2 = new AtomicReference<>(null);

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object1, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    versionId2.set(updateObjectResponse.versionId());
                    // delete v1
                    S3Options s3Options = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey, s3Options).blockingGet();
                })
                .map(deleteObjectRespone -> {
                    Assert.assertNotNull(deleteObjectRespone);
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey);
                })
                .map(listObjectVersionsResponseMaybe -> {
                    // listVersionsResponse should not be empty
                    Assert.assertFalse(listObjectVersionsResponseMaybe.isEmpty().blockingGet());
                    Assert.assertEquals(1, listObjectVersionsResponseMaybe.blockingGet().versions().size());
                    // try to get v1
                    S3Options s3OptionsV1 = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, s3OptionsV1);
                })
                .map(getObjectResponse -> {
                    // v1 should be empty
                    Assert.assertTrue(getObjectResponse.isEmpty().blockingGet());
                    // try to get v2
                    S3Options s3OptionsV2 = S3Options.builder().withVersionId(versionId2.get()).build();
                    return s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, s3OptionsV2);
                })
                .flatMapMaybe(getObjectResponseMaybe -> {
                    // v2 should not be empty
                    Assert.assertFalse(getObjectResponseMaybe.isEmpty().blockingGet());
                    // try to get the latest version
                    return s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey);
                })
                .flatMap(getObjectResponse -> {
                    // latest version should be v2 and not v1
                    Assert.assertEquals(object1, getObjectResponse);
                    Assert.assertNotEquals(object2, getObjectResponse);
                    return Maybe.just(true);
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }


    @Test
    public void testPutAndUpdateAndDeleteUnmodeledObject_2() throws Exception {

        String testKey = "testPutAndUpdateAndDeleteUnmodeledObject_2";
        byte[] object1 = getTestUnmodeledObject();
        byte[] object2 = getTestUnmodeledObject2();

        addRandomTestObjects(S3TypeEnum.STATIC, testKey, 100);

        AtomicReference<String> versionId1 = new AtomicReference<>(null);
        AtomicReference<String> versionId2 = new AtomicReference<>(null);

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object1, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    versionId2.set(updateObjectResponse.versionId());
                    updateTestObject(S3TypeEnum.STATIC, testKey, 20);
                    // delete
                    return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey).blockingGet();
                })
                .map(deleteObjectResponse -> {
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey).blockingGet();
                })
                .map(listObjectVersionsResponse -> {
                    var deleteMarkers = listObjectVersionsResponse.deleteMarkers();
                    Assert.assertNotNull(deleteMarkers);
                    Assert.assertTrue(deleteMarkers.size() > 0);
                    // delete the delete marker
                    S3Options s3Options = S3Options.builder().withVersionId(deleteMarkers.get(0).versionId()).build();
                    return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey, s3Options).blockingGet();
                })
                .map(deleteObjectRespone -> {
                    Assert.assertNotNull(deleteObjectRespone);
                    return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey).blockingGet();
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }


    @Test
    public void testPutAndUpdateAndDeleteUnmodeledObjects() throws Exception {

        String testKey1 = "testPutAndUpdateAndDeleteUnmodeledObjects_1";
        String testKey2 = "testPutAndUpdateAndDeleteUnmodeledObjects_2";
        byte[] object1 = getTestUnmodeledObject();
        byte[] object2 = getTestUnmodeledObject2();

        AtomicReference<String> object1VersionId1 = new AtomicReference<>(null);
        AtomicReference<String> object1VersionId2 = new AtomicReference<>(null);
        AtomicReference<String> object2VersionId1 = new AtomicReference<>(null);
        AtomicReference<String> object2VersionId2 = new AtomicReference<>(null);

        // put object 1
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey1, object1, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    object1VersionId1.set(putObjectResponse.versionId());
                    // update object 1
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey1, object2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    object1VersionId2.set(updateObjectResponse.versionId());
                    // put object 2
                    return s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey2, object1, S3Options.builder().build()).blockingGet();
                })
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    object2VersionId1.set(putObjectResponse.versionId());
                    // update object 2
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey2, object2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    object2VersionId2.set(updateObjectResponse.versionId());
                    // delete object1v1 and object2v2
                    S3Options s3Options = S3Options.builder().withVersionIds(List.of(object1VersionId1.get(), object2VersionId2.get())).build();
                    return s3ClientRxUnderTest.deleteObjectsV2(S3TypeEnum.STATIC, List.of(testKey1, testKey2), s3Options).blockingGet();
                })
                .map(deleteObjectsResponse -> {
                    Assert.assertNotNull(deleteObjectsResponse);
                    Assert.assertEquals(2, deleteObjectsResponse.deleted().size());
                    Assert.assertEquals(0, deleteObjectsResponse.errors().size());
                    Assert.assertTrue(deleteObjectsResponse.deleted().stream().map(DeletedObject::key).collect(Collectors.toList()).containsAll(Set.of(testKey1, testKey2)));
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey1).blockingGet();
                })
                .map(listObjectVersionsResponse -> {
                    Assert.assertEquals(1, listObjectVersionsResponse.versions().size());
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey2).blockingGet();
                })
                .map(listObjectVersionsResponse -> {
                    Assert.assertEquals(1, listObjectVersionsResponse.versions().size());
                    S3Options s3Options = S3Options.builder().withVersionIds(List.of(object1VersionId1.get(), object2VersionId2.get())).build();
                    return listObjectVersionsResponse;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testCopyObject() throws Exception {

        String testSrcKey = "testCopyObject";
        String testDestKey = "testCopyObject_copy";
        String testDestKey2 = "testCopyObject_copy2";

        byte[] bytes1 = getTestUnmodeledObject();
        byte[] bytes2 = getTestUnmodeledObject2();

        AtomicReference<String> versionId1 = new AtomicReference<String>(null);
        AtomicReference<String> versionId2 = new AtomicReference<String>(null);

        AtomicReference<String> eTag1 = new AtomicReference<String>(null);
        AtomicReference<String> eTag2 = new AtomicReference<String>(null);

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testSrcKey, bytes1)
                // put a test source object -> creates source v1
                .flatMap(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    eTag1.set(putObjectResponse.eTag());
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testSrcKey, bytes2);
                })
                // update the source object -> creates source v2
                .flatMap(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId2.set(putObjectResponse.versionId());
                    eTag2.set(putObjectResponse.eTag());
                    S3Options s3Options = S3Options.builder().withVersionId(versionId1.get()).build();
                    return s3ClientRxUnderTest.copyObject(S3TypeEnum.STATIC, testSrcKey,
                            S3TypeEnum.DYNAMIC, testDestKey, s3Options);
                })
                // copy the source v1 to destination
                .flatMap(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.eTag());
                    Assert.assertTrue(eTag1.get().contains(putObjectResponse.eTag()));
                    Assert.assertFalse(eTag2.get().contains(putObjectResponse.eTag()));
                    return s3ClientRxUnderTest.copyObject(S3TypeEnum.STATIC, testSrcKey,
                            S3TypeEnum.DYNAMIC, testDestKey2);
                })
                // copy the source to destination (not specifying any version)
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.eTag());
                    Assert.assertTrue(eTag2.get().contains(putObjectResponse.eTag()));
                    Assert.assertFalse(eTag1.get().contains(putObjectResponse.eTag()));
                    return putObjectResponse;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testGeneratePresignedUrlToGetObject() throws Exception {

        String testKey = "testGeneratePresignedUrlToGetObject";

        byte[] bytes1 = getTestUnmodeledObject();
        byte[] bytes2 = getTestUnmodeledObject2();

        AtomicReference<String> versionId1 = new AtomicReference<String>(null);
        AtomicReference<String> versionId2 = new AtomicReference<String>(null);

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, bytes1)
                .flatMap(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId1.set(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, bytes2);
                })
                .flatMap(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    versionId2.set(putObjectResponse.versionId());
                    S3PresignedToGetRequest request = S3PresignedToGetRequest.builder()
                            .withS3Type(S3TypeEnum.STATIC)
                            .withKeyRelative(testKey)
                            .withSignatureValidityInMins(10)
                            .withVersionId(versionId1.get())
                            .build();
                    return s3ClientRxUnderTest.generatePresignedUrl(request);
                })
                .flatMap(presignedUrl -> {
                    Assert.assertNotNull(presignedUrl);
                    Assert.assertTrue(presignedUrl.contains(testKey));
                    Assert.assertTrue(presignedUrl.contains("?versionId=" + versionId1.get()));
                    Assert.assertFalse(presignedUrl.contains("?versionId=" + versionId2.get()));
                    S3PresignedToGetRequest request = S3PresignedToGetRequest.builder()
                            .withS3Type(S3TypeEnum.STATIC)
                            .withKeyRelative(testKey)
                            .withSignatureValidityInMins(10)
                            .withVersionId(versionId2.get())
                            .build();
                    return s3ClientRxUnderTest.generatePresignedUrl(request);
                })
                .flatMap(presignedUrl -> {
                    Assert.assertNotNull(presignedUrl);
                    Assert.assertTrue(presignedUrl.contains(testKey));
                    Assert.assertTrue(presignedUrl.contains("?versionId=" + versionId2.get()));
                    Assert.assertFalse(presignedUrl.contains("?versionId=" + versionId1.get()));
                    S3PresignedToGetRequest request = S3PresignedToGetRequest.builder()
                            .withS3Type(S3TypeEnum.STATIC)
                            .withKeyRelative(testKey)
                            .withSignatureValidityInMins(10)
                            .build();
                    return s3ClientRxUnderTest.generatePresignedUrl(request);
                })
                .flatMap(presignedUrl -> {
                    Assert.assertNotNull(presignedUrl);
                    Assert.assertTrue(presignedUrl.contains(testKey));
                    Assert.assertFalse(presignedUrl.contains("?versionId="));
                    S3PresignedToGetRequest request = S3PresignedToGetRequest.builder()
                            .withS3Type(S3TypeEnum.STATIC)
                            .withKeyRelative(testKey)
                            .withSignatureValidityInMins(10)
                            .withVersionId("invalid-version-id")
                            .build();
                    return s3ClientRxUnderTest.generatePresignedUrl(request);
                })
                .onErrorResumeNext(throwable -> {
                    Assert.assertTrue(throwable instanceof NotFoundException);
                    return Single.just(throwable.getMessage());
                })
                .test().awaitCount(1).assertNoErrors();
    }

    /*
        Testing S3Client APIs behavior when a bucket's versioning is enabled on the fly
     */
    @Test
    public void testEnablingVersioningOnTheFly() throws Exception {

        String testKey = "testEnablingVersioningOnTheFly";
        byte[] object = getTestUnmodeledObject();
        byte[] object2 = getTestUnmodeledObject2();

        String staticBucketFullName = "devkubvir-devtest03-dnp-static";
        boolean originalVersioningEnabledValueOnStaticBucket = isBucketVersioningEnabled(staticBucketFullName);

        if (originalVersioningEnabledValueOnStaticBucket) {
            disableBucketVersioning(staticBucketFullName);
            Assert.assertFalse(isBucketVersioningEnabled(staticBucketFullName));
        }

        // put test object when versioning is not enabled on static bucket
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    // update object 1
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object2).blockingGet();
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();

        // now enable versioning on static bucket and verify if all APIs work correctly
        enableBucketVersioning("devkubvir-devtest03-dnp-static");
        Assert.assertTrue(isBucketVersioningEnabled(staticBucketFullName));
        PowerMockito.doAnswer(inv -> {
            var versioningEnabledS3Types = List.of(S3TypeEnum.STATIC, S3TypeEnum.STATIC);
            return versioningEnabledS3Types.contains(inv.getArgument(0));
        }).when((BaseS3Client) s3ClientRxUnderTest, "isVersioningSupported", any(S3TypeEnum.class));

        AtomicReference<String> versionId1 = new AtomicReference<String>(null);
        AtomicReference<String> versionId2 = new AtomicReference<String>(null);
        AtomicReference<String> deleteMarker = new AtomicReference<String>(null);

        s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey).map(listObjectVersionsResponse -> {
            // only one version should exist
            Assert.assertEquals(1, listObjectVersionsResponse.versions().size());
            Assert.assertTrue(listObjectVersionsResponse.versions().get(0).versionId().equals("null"));
            // get the latest version of the object
            return s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey).blockingGet();
        }).map(bytes -> {
            // should be the object2
            Assert.assertEquals(new String(object2, StandardCharsets.UTF_8), new String(bytes, StandardCharsets.UTF_8));
            // update object -> should create a new version
            return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey, object).blockingGet();
        }).map(putObjectResponse -> {
            Assert.assertNotNull(putObjectResponse.versionId());
            versionId2.set(putObjectResponse.versionId());
            // list object versions
            return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey).blockingGet();
        }).map(listObjectVersionsResponse -> {
            // should expect 2 versions
            // 1. versionId != null (when the object was updated after enabling versioning)
            // 2. versionId = null (when the object was put before enabling versioning)
            Assert.assertEquals(2, listObjectVersionsResponse.versions().size());
            Assert.assertFalse(listObjectVersionsResponse.versions().get(0).versionId().equals("null"));
            Assert.assertTrue(listObjectVersionsResponse.versions().get(1).versionId().equals("null"));
            // get the v2 of the object
            return s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey,
                    S3Options.builder().withVersionId(versionId2.get()).build()).blockingGet();
        }).map(bytes -> {
            // should be the object2
            Assert.assertEquals(new String(object, StandardCharsets.UTF_8), new String(bytes, StandardCharsets.UTF_8));
            // delete the latest version of the object -> creates a delete marker
            return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey).blockingGet();
        }).map(deleteObjectResponse -> {
            Assert.assertNotNull(deleteObjectResponse);
            deleteMarker.set(deleteObjectResponse.versionId());
            return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey).blockingGet();
        }).map(listObjectVersionsResponse -> {
            Assert.assertTrue(listObjectVersionsResponse.deleteMarkers().size() > 0);
            // get the latest version of the object -> should throw not found error internally and return empty
            return s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey).isEmpty().blockingGet();
        }).map(isEmpty -> {
            // should be empty
            Assert.assertTrue(isEmpty);
            System.out.println(s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.STATIC, testKey).blockingGet().deleteMarkers());
            System.out.println(deleteMarker.get());
            // delete the delete marker -> deletes the object permanently
            return s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.STATIC, testKey,
                    S3Options.builder().withVersionId(deleteMarker.get()).build()).blockingGet();
        }).map(deleteObjectResponse -> {
            // the deleted object should be a delete marker
            Assert.assertTrue(deleteObjectResponse.deleteMarker());
            return s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, testKey).blockingGet();
        }).map(bytes -> {
            // should be the object2
            Assert.assertEquals(new String(object, StandardCharsets.UTF_8), new String(bytes, StandardCharsets.UTF_8));
            return bytes;
        }).doOnError(Throwable::printStackTrace).doFinally(() -> {
            // clear the contents and put back to original state
            clearBucket(staticBucketFullName).onFailure(Throwable::printStackTrace).get();
            boolean currentVersioningEnabledValueOnStaticBucket = isBucketVersioningEnabled(staticBucketFullName);
            if (originalVersioningEnabledValueOnStaticBucket != currentVersioningEnabledValueOnStaticBucket) {
                if (originalVersioningEnabledValueOnStaticBucket) {
                    enableBucketVersioning(staticBucketFullName);
                } else {
                    disableBucketVersioning(staticBucketFullName);
                }
            }
            PowerMockito.doCallRealMethod()
                    .when((BaseS3Client) s3ClientRxUnderTest, "isVersioningSupported", any(S3TypeEnum.class));
        }).test().awaitCount(1).assertNoErrors();
    }


    // helpers
    public static JsonObject getTestModeledObject() {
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
                )
                .put("lastUpdatedDateTime", 1610666955348L);
    }

    public static JsonObject getTestModeledObject2() {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                )
                .put("lastUpdatedDateTime", 1610666955348L);
    }

    public static JsonObject getTestModeledObjectV2() {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 2)
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "donald@duck.com")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                )
                .put("lastUpdatedDateTime", 1610666955348L);
    }

    public static byte[] getTestUnmodeledObject() {
        return "Hello World!".getBytes();
    }

    public static String getTestUnmodeledObjectAsString() {
        return "Hello World!";
    }

    public static byte[] getTestUnmodeledObject2() {
        return "HELLO WORLD!".getBytes();
    }

    public static void addRandomTestObjects(S3TypeEnum s3TypeEnum, String prefix, int count) {
        for (int i = 0; i < count; i++) {
            String key = prefix + i;
            s3ClientRxUnderTest.putUnmodeledObjectAsBytes(s3TypeEnum, key, key.getBytes()).blockingGet();
        }
    }

    public static void updateTestObject(S3TypeEnum s3TypeEnum, String key, int count) {
        for (int i = 0; i < count; i++) {
            s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(s3TypeEnum, key, key.getBytes()).blockingGet();
        }
    }

    private static void injectEnvironmentVariable(String key, String value)
            throws Exception {

        Class<?> processEnvironment = Class.forName("java.lang.ProcessEnvironment");

        Field unmodifiableMapField = getAccessibleField(processEnvironment, "theUnmodifiableEnvironment");
        Object unmodifiableMap = unmodifiableMapField.get(null);
        injectIntoUnmodifiableMap(key, value, unmodifiableMap);

        Field mapField = getAccessibleField(processEnvironment, "theEnvironment");
        Map<String, String> map = (Map<String, String>) mapField.get(null);
        map.put(key, value);
    }

    private static Field getAccessibleField(Class<?> clazz, String fieldName)
            throws NoSuchFieldException {

        Field field = clazz.getDeclaredField(fieldName);
        field.setAccessible(true);
        return field;
    }

    private static void injectIntoUnmodifiableMap(String key, String value, Object map)
            throws ReflectiveOperationException {

        Class unmodifiableMap = Class.forName("java.util.Collections$UnmodifiableMap");
        Field field = getAccessibleField(unmodifiableMap, "m");
        Object obj = field.get(map);
        ((Map<String, String>) obj).put(key, value);
    }

    private static S3ClientRxImpl getS3Client(boolean enableCache, boolean unauthorized, boolean unreachable, WvCacheConfig cacheCfg) throws Exception {
        MemcachedClientRxImpl memcachedClientRxToTest = null;
        if (unreachable) {
            memcachedClientRxToTest = unreachableMemcachedClientRx;
        } else if (unauthorized) {
            memcachedClientRxToTest = unauthorizedMemcachedClientRx;
        } else {
            memcachedClientRxToTest = memcachedClientRx;
        }

        var cacheAdapter = S3ClientRxCacheAdapterImpl.Builder.newInstance()
                .withMemcachedClient(memcachedClientRxToTest)
                .withLogger(contextLogger)
                .withWvCachingEnabled(enableCache)
                .withWvCacheConfig(cacheCfg)
                .withMetricRegistry(new TLDBCacheMetricRegistry(
                        TLDBClientRxCacheAdapterImpl.class,
                        moduleContext))
                .withCacheInvalidator(CacheInvalidator.newInstance(contextLogger))
                .build();

        return new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistry,
                clientSchemaManager,
                dnpPolicyClientRxImplMock,
                solutionClientMock,
                Mockito.mock(RedisClient.class),
                eventClientRxMock,
                messageClientRxMock,
                WvFactGenerationConfig.create(false, false),
                wvAccessControls,
                contextLogger,
                moduleContext,
                cacheAdapter,
                dnpContextRxMock);
    }

    private static void mockGetLatestCustomizationFromRedis(S3ClientRxImpl s3ClientRxImpl, List<String> schemas) throws Exception {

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
            List<SchemaRegistryInfo> schemaRegistryInfoList = clientSchemaManager.toRegistryInfoList(schemasMatched).get();
            clientSchemaManager.loadSchema(schemaRegistryInfoList);
            customization.setSchemaRegistryInfo(schemaRegistryInfoList.get(0));
            String rules = ResourceUtils.loadResource("s3/rules/test-rules.json");
            customization.setBusinessRuleValidatorManager(new BusinessRuleValidatorManager(rules, contextLogger));
            return Single.just(customization);
        }).when((BaseS3Client) s3ClientRxImpl, "getLatestCustomizationFromRedis", anyString(), anyString());

    }

    private void testObjectFetchedDirectlyFromS3(S3ClientRx s3ClientRx, String testKey, JsonObject jsonObject) {

        s3ClientRx.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    return s3ClientRx.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromS3 -> {
                    Assert.assertNotNull(getObjectFromS3);
                    Assert.assertNotNull(getObjectFromS3.getMap());
                    Assert.assertTrue(compareModeledObjects(jsonObject, getObjectFromS3, true));
                    return s3ClientRx.getModeledObject(S3TypeEnum.STATIC, testKey, S3Options.builder().build()).blockingGet();
                })
                .map(getObjectFromS3SkipCache -> {
                    Assert.assertNotNull(getObjectFromS3SkipCache);
                    Assert.assertNotNull(getObjectFromS3SkipCache.getMap());
                    Assert.assertTrue(compareModeledObjects(jsonObject, getObjectFromS3SkipCache, true));
                    return getObjectFromS3SkipCache;
                })
                .doOnError(throwable -> {
                    Assert.fail("Should not have failed");
                })
                .test().awaitCount(1).assertNoErrors();
    }

}