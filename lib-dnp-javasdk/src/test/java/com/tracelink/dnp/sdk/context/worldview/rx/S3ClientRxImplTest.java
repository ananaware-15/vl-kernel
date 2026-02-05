package com.tracelink.dnp.sdk.context.worldview.rx;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedUrlParams;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv4.DatameshPipelineManagerDataMeshFactV4;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.NoOpCacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.utils.MockHttpResponseImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.CaseUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.rule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import com.tracelink.wvcache.LockAcquisitionException;
import com.tracelink.wvcache.utils.CacheExceptionUtils;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.internal.operators.single.SingleObserveOn;
import io.vertx.reactivex.core.Vertx;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for the S3ClientRxImpl class
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
@PrepareForTest({DefaultMetricRegistry.class, S3Utils.class, S3ClientOwner.class, TLRedisClientRegistry.class})
public class S3ClientRxImplTest extends S3ClientTestBase {
    static S3ClientRxImpl s3ClientRxUnderTest;
    static S3ClientRxImpl unauthorizedS3ClientRxUnderTest;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";
    static String userId = "userId";
    static String agentId = "agentId";
    static String solutionId = "solutionId";
    static String contextualOwnerId = "contextualOwnerId";
    static String partnerNodeId = "partnerNodeId";
    static String processNetworkId = "processNetworkId";

    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static MessageClientRx messageClientRxMock;
    private static EventClientRx eventClientRxMock;
    private static SolutionClient solutionClientMock;
    private static S3ClientRxImpl s3ClientRx;
    private static RedisClient redisClientMock;

    public static final String AWS_SERVICE_EXCEPTION = "aws service exception.";

    public static final String PARTITION_BY_OWNER_ID = "ownerid=";

    @Mock
    private S3Options s3OptionsMock = Mockito.mock(S3Options.class);

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientUnderTest() throws Exception {
        PowerMockito.mockStatic(S3Utils.class);
        TestUtils.setupMicrometerMetrics();

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);

        // load schemas
        List<String> schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-with-agentId.json"));

        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);

        dnpContextRxMock = Mockito.mock(DnpContextRx.class);

        dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Headers headersMock = Mockito.mock(Headers.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextRxMock.log()).thenReturn(contextLogger);

        //To mock the ConfigurationClient of DnpContextRx
        ConfigurationClient mockedConfigurationClient = mock(ConfigurationClient.class);
        when(mockedConfigurationClient.getValue(anyString(), any(), any())).thenReturn(false);
        Mockito.when(dnpContextRxMock.configuration()).thenReturn(mockedConfigurationClient);

        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        Mockito.when(dnpPolicyClientRxImplMock.verify("policy that returns false")).thenReturn(Single.just(false));
        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);

        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        Mockito.when(tokenClientMock.getAgentId()).thenReturn(agentId);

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

        redisClientMock = Mockito.mock(RedisClient.class);
        TLRedisClient tlRedisClientMock = Mockito.mock(TLRedisClient.class);

        Mockito.when(redisClientMock.init())
                .thenReturn(Single.just(tlRedisClientMock));

        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
                clientSchemaManager,
                dnpPolicyClientRxImplMock,
                solutionClientMock,
                redisClientMock,
                eventClientRxMock,
                messageClientRxMock,
                WvFactGenerationConfig.create(false, false),
                wvAccessControls,
                contextLogger,
                moduleContext,
                cacheAdapterMock,
                dnpContextRxMock,
                null);

        s3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);
        unauthorizedS3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);
        WorldviewClientRxImpl worldviewClientRxMock = Mockito.mock(WorldviewClientRxImpl.class);
        Mockito.when(dnpContextRxMock.worldview()).thenReturn(worldviewClientRxMock);
        Mockito.when(worldviewClientRxMock.s3()).thenReturn(s3ClientRxUnderTest);

        PowerMockito.doReturn(false)
                .when((BaseS3Client) unauthorizedS3ClientRxUnderTest, "hasAccess", Mockito.anyString(),
                        Mockito.anyMap(), anyBoolean());
        PowerMockito.doReturn(Single.just(false))
                .when((BaseS3Client) unauthorizedS3ClientRxUnderTest, "hasAccess", Mockito.any(),
                        Mockito.anyString(), Mockito.anyBoolean());
        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTest, "isDeltaCalculationNeeded", nullable(TLCustomizationCache.Customization.class),
                        nullable(TLROTSchemaInfoCache.ROTSchemaInfo.class));
        PowerMockito.mockStatic(TLRedisClientRegistry.class);
        TLRedisClientProvider tlRedisClientProvider = Mockito.mock(TLRedisClientProvider.class);
        PowerMockito.when(TLRedisClientRegistry.getProvider())
                .thenReturn(tlRedisClientProvider);
        tlRedisClientMock = Mockito.mock(TLRedisClient.class);
        Mockito.when(tlRedisClientProvider.getClient()).thenReturn(Single.just(tlRedisClientMock));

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
            return Single.just(Optional.of(customization));
        }).when((BaseS3Client) s3ClientRxUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString(), any(), any());

        // add a test modeled json object
        String testKey1 = "test-json-object";
        JsonObject jsonObject = new JsonObject()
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

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        final PutObjectResponse[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey1, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .blockingGet();
        Assert.assertNotNull(out1[0]);
        Assert.assertNotNull(out1[0].serverSideEncryption());
        Assert.assertEquals(ServerSideEncryption.AES256, out1[0].serverSideEncryption());
        Assert.assertNull(err1[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        // add a test unmodeled object
        String testKey2 = "test-bytes";
        byte[] testByteArray = new String("Hello World!").getBytes();

        // get previous metrics
        previousCounterValues = getCounterValues(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES);
        previousTimerValues = getTimerValues(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES);

        final PutObjectResponse[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2, testByteArray, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .blockingGet();
        Assert.assertNotNull(out2[0]);
        Assert.assertNotNull(out2[0].serverSideEncryption());
        Assert.assertEquals(ServerSideEncryption.AES256, out2[0].serverSideEncryption());
        Assert.assertNull(err2[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES, previousCounterValues, previousTimerValues, 1, 0);

        //add an object to the "transfer" bucket
        addToBucket(S3TypeEnum.TRANSFER);

        //add an object to the "quarantine" bucket
        addToBucket(S3TypeEnum.QUARANTINE);
    }

    public static S3ClientRxImpl getS3ClientRxImpl() throws Exception {
       return s3ClientRxUnderTest;
    }

    private static void addToBucket(S3TypeEnum s3TypeEnum) throws Exception {

        // add a test modeled json object
        String testKey1 = "test-json-object";
        JsonObject jsonObject = new JsonObject()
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

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        s3ClientRxUnderTest.putModeledObject(s3TypeEnum, testKey1, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testHeadObject() throws Exception {
        String testKey = "testHeadObject";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.HEAD_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.HEAD_OBJECT);

        // try calling HEAD on an object that does not exist yet
        s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey)
                .isEmpty()
                .map(isEmpty -> {
                    assertTrue(isEmpty);
                    return isEmpty;
                }).test().awaitCount(1).assertNoErrors();

        // test on a modeled object
        String testKey1 = "testHeadObject-modeledObject";
        JsonObject jsonObject = new JsonObject()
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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey1, jsonObject)
                .flatMap(putObjectResponse -> {
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey1).toSingle();
                })
                .map(headObjectResponse -> {
                    // verify the response
                    assertNotNull(headObjectResponse);
                    assertNotNull(headObjectResponse.eTag());
                    assertNotNull(headObjectResponse.lastModified());
                    assertNotNull(headObjectResponse.contentLength());
                    assertNotNull(headObjectResponse.metadata());
                    for (String key : headObjectResponse.metadata().keySet()) {
                        assertTrue(CaseUtils.isCamelCase(key));
                    }
                    // test for createdByUserId field in metadata
                    assertTrue(headObjectResponse.metadata().containsKey(CREATED_BY_USER_ID));
                    assertEquals(userId, headObjectResponse.metadata().get(CREATED_BY_USER_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_BY_USER_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(CREATION_DATE_TIME));
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_DATE_TIME));

                    return headObjectResponse;
                }).test().assertNoErrors().awaitCount(1);

        // update the modeled object to test lastUpdatedUserId
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey1, jsonObject)
                .map(putObjectResponse -> {
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey1).blockingGet();
                })
                .map(headObjectResponse -> {
                    // check the response contains metadata
                    assertNotNull(headObjectResponse);
                    assertNotNull(headObjectResponse.metadata());
                    // test for lastUpdatedByUserId field in metadata
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_BY_USER_ID));
                    Assert.assertEquals(userId, headObjectResponse.metadata().get(LAST_UPDATED_BY_USER_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(CREATED_BY_USER_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_DATE_TIME));
                    assertTrue(headObjectResponse.metadata().containsKey(CREATION_DATE_TIME));
                    return headObjectResponse;
                }).test().assertNoErrors().awaitCount(1);

        // test on an unmodeled object
        String testKey2 = "testHeadObject-unmodeledObject";
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2, testKey2.getBytes())
                .flatMap(putObjectResponse -> {
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey2).toSingle();
                })
                .map(headObjectResponse -> {
                    // verify the response
                    assertNotNull(headObjectResponse);
                    assertNotNull(headObjectResponse.eTag());
                    assertNotNull(headObjectResponse.lastModified());
                    assertNotNull(headObjectResponse.contentLength());
                    assertNotNull(headObjectResponse.metadata());
                    for (String key : headObjectResponse.metadata().keySet()) {
                        assertTrue(CaseUtils.isCamelCase(key));
                    }
                    // test for createdByUserId field in metadata
                    assertTrue(headObjectResponse.metadata().containsKey(CREATED_BY_USER_ID));
                    assertEquals(userId, headObjectResponse.metadata().get(CREATED_BY_USER_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_BY_USER_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(CREATION_DATE_TIME));
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_DATE_TIME));

                    return headObjectResponse;
                }).test().assertNoErrors().awaitCount(1);

        // update the unmodeled object to test lastUpdatedUserId
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2)
                .map(testObject -> {
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2, testObject).blockingGet();
                })
                .map(putObjectResponse -> {
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey2).blockingGet();
                })
                .map(headObjectResponse -> {
                    // check the response contains metadata
                    assertNotNull(headObjectResponse);
                    assertNotNull(headObjectResponse.metadata());
                    // test for lastUpdatedByUserId field in metadata
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_BY_USER_ID));
                    Assert.assertEquals(userId, headObjectResponse.metadata().get(LAST_UPDATED_BY_USER_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(CREATED_BY_USER_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_DATE_TIME));
                    assertTrue(headObjectResponse.metadata().containsKey(CREATION_DATE_TIME));
                    return headObjectResponse;
                }).test().assertNoErrors().awaitCount(1);

        // verify metrics
        verifyMetrics(S3MetricsEnum.HEAD_OBJECT, previousCounterValues, previousTimerValues, 5, 0);
    }

    @Test
    public void testHeadObject_modifiedByAgent() throws Exception {
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.HEAD_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.HEAD_OBJECT);

        // test on a modeled object
        String testKey = "testHeadObject-agentIdFields-modeledObject";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema-with-agentId.json")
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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject)
                .flatMap(putObjectResponse -> {
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey).toSingle();
                })
                .map(headObjectResponse -> {
                    // verify the response
                    assertNotNull(headObjectResponse);
                    assertNotNull(headObjectResponse.eTag());
                    assertNotNull(headObjectResponse.lastModified());
                    assertNotNull(headObjectResponse.contentLength());
                    assertNotNull(headObjectResponse.metadata());
                    for (String key : headObjectResponse.metadata().keySet()) {
                        assertTrue(CaseUtils.isCamelCase(key));
                    }
                    // test for createdByAgentId field in metadata
                    assertTrue(headObjectResponse.metadata().containsKey(CREATED_BY_AGENT_ID));
                    assertEquals(agentId, headObjectResponse.metadata().get(CREATED_BY_AGENT_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_BY_AGENT_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(CREATION_DATE_TIME));
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_DATE_TIME));

                    return headObjectResponse;
                }).test().assertNoErrors().awaitCount(1);

        // update the modeled object to test lastUpdatedAgentId
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject)
                .map(putObjectResponse -> {
                    return s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey).blockingGet();
                })
                .map(headObjectResponse -> {
                    // check the response contains metadata
                    assertNotNull(headObjectResponse);
                    assertNotNull(headObjectResponse.metadata());
                    // test for lastUpdatedByUserId field in metadata
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_BY_AGENT_ID));
                    Assert.assertEquals(agentId, headObjectResponse.metadata().get(LAST_UPDATED_BY_AGENT_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(CREATED_BY_AGENT_ID));
                    assertTrue(headObjectResponse.metadata().containsKey(LAST_UPDATED_DATE_TIME));
                    assertTrue(headObjectResponse.metadata().containsKey(CREATION_DATE_TIME));
                    return headObjectResponse;
                }).test().assertNoErrors().awaitCount(1);

        // verify metrics
        verifyMetrics(S3MetricsEnum.HEAD_OBJECT, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testPutAndUpdateModeledObject_WithPartnerNodeId() throws Exception {
        String testKey = "testPutAndUpdateModeledObject_WithPartnerNodeId";

        //To enable the cache & to stub the required objects & methods
        WvCacheConfig wvCacheConfig = mock(WvCacheConfig.class);
        when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(true);
        when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfig);
        when(cacheAdapterMock.getWvCacheConfig().isEnableS3DataCache()).thenReturn(true);

        CacheInvalidator cacheInvalidator = mock(CacheInvalidator.class);
        when(cacheAdapterMock.getCacheInvalidator()).thenReturn(cacheInvalidator);

        MemcachedClientRxImpl memcachedClientRx = mock(MemcachedClientRxImpl.class);
        when(cacheAdapterMock.getMemcachedClient()).thenReturn(memcachedClientRx);
        CacheInvalidator.Result result = CacheInvalidator.Result.newInstance("key");
        result.setSuccess(true);
        when(cacheInvalidator.lockKey(any(MemcachedClientRx.class), anyString(), anyInt()))
                .thenReturn(Single.just(result));

        when(cacheInvalidator.invalidateKey(any(MemcachedClientRx.class), anyString()))
                .thenReturn(Single.just(result));

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("partnerNodeId", partnerNodeId)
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

        // put test object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject)
                .doOnSuccess(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // try to update the test object with the same partnerNodeId
        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("partnerNodeId", partnerNodeId)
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
                );

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2)
                .doOnSuccess(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // try to update the test object with a different partnerNodeId
        JsonObject jsonObject3 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("partnerNodeId", "differentPartnerNodeId")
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
                );

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject3)
                .doOnSuccess(putObjectResponse -> {
                    Assert.assertNull(putObjectResponse);
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);
                    Assert.assertTrue(throwable.getMessage().contains("partnerNodeId is immutable field and the value of this field has been set and cannot be updated"));
                })
                .test()
                .awaitCount(1);
    }

    @Test
    public void testPutAndUpdateModeledObject_WithProcessNetworkId() throws Exception {
        String testKey = "testPutAndUpdateModeledObject_WithProcessNetworkId";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("processNetworkId", processNetworkId)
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

        // put test object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject)
                .doOnSuccess(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // try to update the test object with the same processNetworkId
        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("processNetworkId", processNetworkId)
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
                );

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2)
                .doOnSuccess(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // try to update the test object with a different processNetworkId
        JsonObject jsonObject3 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("processNetworkId", "differentprocessNetworkId")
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
                );

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject3)
                .doOnSuccess(putObjectResponse -> {
                    Assert.assertNull(putObjectResponse);
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);
                    Assert.assertTrue(throwable.getMessage().contains("processNetworkId is immutable field and the value of this field has been set and cannot be updated"));
                })
                .test()
                .awaitCount(1);
    }

    @Test
    public void testGetPresignedUrl_Authorized() {
        // make opa return true (approving the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        s3ClientRxUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, "test-json-object", 10)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(result -> result.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
    }

    @Test
    public void testGetPresignedUrl_Authorized_WithCustomFileName() {
        // make opa return true (approving the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        // add custom filename in S3Options
        S3Options s3Options = S3Options.builder().withCustomFilenameForDownload("hello_world.txt").build();
        s3ClientRxUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, "test-json-object", 10, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertValue(result -> result.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"))
                .assertValue(result -> result.contains("response-content-disposition"));

    }

    @Test
    public void testGetPresignedUrl_UnAuthorized() {
        // make opa return false (disapproving the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(false));
        s3ClientRxUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, "test-json-object", 10)
                .test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof ForbiddenException)
                .assertErrorMessage("caller is not authorized to run getPresignedUrl");
    }

    @Test
    public void testGetPresignedUrl_ObjectNotFound() {
        // make opa return true (approving the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        // add custom filename in S3Options
        S3Options s3Options = S3Options.builder().withCustomFilenameForDownload("hello_world.txt").build();

        String fullKey = S3TypeEnum.DYNAMIC.name() + "/" + "default/" + appName + "/test-json-object-that-does-not-exists";
        s3ClientRxUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, "test-json-object-that-does-not-exists", 10, s3Options)
                .test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof NotFoundException)
                .assertError(throwable -> !throwable.getMessage().contains(fullKey));
    }

    @Test
    public void testGeneratePresignedUrlToGetObject_Authorized() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GENERATE_PRESIGNED_URL);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GENERATE_PRESIGNED_URL);

        String testKey = "test-json-object";
        // generate presigned url to get object
        S3PresignedToGetRequest request = Try.of(() -> S3PresignedToGetRequest.builder()
                .withS3Type(S3TypeEnum.TRANSFER)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .build()).get();
        s3ClientRxUnderTest.generatePresignedUrl(request)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertValue(result -> result.startsWith("https://devkubvir-devtest03-dnp-transfer.s3.amazonaws.com"));

        // generate presigned url to get object with url parameters
        String contentDisposition = "myTextFile";
        String contentType = "text";
        S3PresignedToGetRequest request2 = Try.of(() -> S3PresignedToGetRequest.builder()
                .withS3Type(S3TypeEnum.DYNAMIC)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .withUrlParams(S3PresignedUrlParams.builder()
                        .withContentDisposition(contentDisposition)
                        .withContentType(contentType)
                        .build())
                .build()).get();
        s3ClientRxUnderTest.generatePresignedUrl(request2)
                .map(url -> {
                    Assert.assertTrue(url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
                    Assert.assertTrue(url.contains(contentDisposition));
                    Assert.assertTrue(url.contains(contentType));
                    return url;
                })
                .test()
                .awaitCount(1);

        // verify metrics
        verifyMetrics(S3MetricsEnum.GENERATE_PRESIGNED_URL, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testGeneratePresignedUrlToGetObject_Unauthorized() throws Exception {

        String testKey = "testGeneratePresignedUrlToGetObject_Unauthorized";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GENERATE_PRESIGNED_URL);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GENERATE_PRESIGNED_URL);

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.TRANSFER, testKey, testKey.getBytes())
                .test().awaitCount(1).assertNoErrors();

        long previousErrorCounts = getErrorCounts(AccessDeniedException.class, "401");
        S3PresignedToGetRequest request = Try.of(() -> S3PresignedToGetRequest.builder()
                .withS3Type(S3TypeEnum.TRANSFER)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .build()).get();
        unauthorizedS3ClientRxUnderTest.generatePresignedUrl(request)
                .test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof AccessDeniedException)
                .assertErrorMessage("User does not have access to the object to create GET presigned URL");

        // verify metrics
        verifyMetrics(S3MetricsEnum.GENERATE_PRESIGNED_URL, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(AccessDeniedException.class, "401", previousErrorCounts, 1);
    }

    @Test
    public void testGeneratePresignedUrlToGetObject_ObjectNotFound() throws WvClientException {

        String testKey = "test-json-object-that-does-not-exists";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GENERATE_PRESIGNED_URL);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GENERATE_PRESIGNED_URL);

        // generate presigned url to put object
        S3PresignedToGetRequest request = Try.of(() -> S3PresignedToGetRequest.builder()
                .withS3Type(S3TypeEnum.DYNAMIC)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .build()).get();

        String fullKey = S3TypeEnum.DYNAMIC.name() + "/" + "default/" + appName + "/" + testKey;
        long previousErrorCounts = getErrorCounts(NotFoundException.class, "404");
        s3ClientRxUnderTest.generatePresignedUrl(request)
                .test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof NotFoundException)
                .assertError(throwable -> !throwable.getMessage().contains(fullKey));

        // verify metrics
        verifyMetrics(S3MetricsEnum.GENERATE_PRESIGNED_URL, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(NotFoundException.class, "404", previousErrorCounts, 1);
    }

    @Test
    public void testGeneratePresignedUrlToPutObject_Authorized() throws WvClientException {
        String testKey = "testGeneratePresignedUrlToPutObject_Authorized";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GENERATE_PRESIGNED_URL);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GENERATE_PRESIGNED_URL);

        // generate presigned url to put object
        S3PresignedToPutRequest request = Try.of(() -> S3PresignedToPutRequest.builder()
                .withS3Type(S3TypeEnum.DYNAMIC)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .build()).get();
        s3ClientRxUnderTest.generatePresignedUrl(request)
                .map(url -> {
                    Assert.assertTrue(url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
                    String[] signedHeaders = url.split("X-Amz-SignedHeaders=");
                    assertTrue(signedHeaders.length > 1);
                    assertTrue(!signedHeaders[1].contains("x-amz-server-side-encryption"));
                    return url;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // generate presigned url to put object with url parameters
        String contentDisposition = "myTextFile";
        String contentType = "text";
        S3PresignedToPutRequest request2 = Try.of(() -> S3PresignedToPutRequest.builder()
                .withS3Type(S3TypeEnum.DYNAMIC)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .withUrlParams(S3PresignedUrlParams.builder()
                        .withContentDisposition(contentDisposition)
                        .withContentType(contentType)
                        .build())
                .build()).get();
        s3ClientRxUnderTest.generatePresignedUrl(request2)
                .map(url -> {
                    Assert.assertTrue(url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
                    Assert.assertTrue(url.contains(contentDisposition));
                    Assert.assertTrue(url.contains(contentType));
                    return url;
                })
                .test()
                .awaitCount(1);

        // verify metrics
        verifyMetrics(S3MetricsEnum.GENERATE_PRESIGNED_URL, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testGeneratePresignedUrlToPutObjectV2() {
        String testKey = "testGeneratePresignedUrlToPutObjectV2";

        // generate presigned url to put object
        S3PresignedToPutRequest request = Try.of(() -> S3PresignedToPutRequest.builder()
                .withS3Type(S3TypeEnum.DYNAMIC)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .build()).get();
        s3ClientRxUnderTest.generatePresignedUrlV2(request)
                .map(url -> {
                    Assert.assertTrue(url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
                    String[] signedHeaders = url.split("X-Amz-SignedHeaders=");
                    assertTrue(signedHeaders.length > 1);
                    assertTrue(signedHeaders[1].contains("x-amz-server-side-encryption"));
                    return url;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    /**
     * To test the generated presigned URL starts with the correct prefix and contains the correct response content disposition.
     */
    @Test
    public void testGeneratePresignedUrlToGetObjectV2() {
        String testKey = "test-json-object";
        String customFilenameForDownload = "myTextFile";
        String responseContentDisposition = "attachment; filename*=utf-8''" + customFilenameForDownload;

        S3PresignedToGetRequest request = Try.of(() -> S3PresignedToGetRequest.builder()
                .withS3Type(S3TypeEnum.DYNAMIC)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .withCustomFilenameForDownload(customFilenameForDownload)
                .build()).get();
        s3ClientRxUnderTest.generatePresignedUrlV2(request)
                .map(urlStr -> {
                    assertTrue(urlStr.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
                    // Create a new URI object from the string URL
                    URI url = new URI(urlStr);
                    // Get the query string from the URI object
                    String query = url.getQuery();
                    assertTrue(query.contains(responseContentDisposition));
                    return url;
                })
                .test()
                .awaitCount(1);
    }

    @Test
    public void testCopyObject_betweenPath() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.COPY_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.COPY_OBJECT);

        String testSrcKey = "test-json-object";
        String testDestKey = "test-json-object-copy-1";

        final PutObjectResponse[] out = {null};
        final Throwable[] err = {null};

        // copy from source to destination
        s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC, testSrcKey, S3TypeEnum.DYNAMIC, testDestKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result
        Assert.assertNotNull(out[0].serverSideEncryption());
        Assert.assertEquals(ServerSideEncryption.AES256, out[0].serverSideEncryption());
        Assert.assertNull(err[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.COPY_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        // check if object exists at destination
        final Boolean[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testDestKey)
                .doOnSuccess(exists -> {
                    out2[0] = exists;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);       // expecting the result to be true
        Assert.assertTrue(out2[0]);
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testCopyObject_betweenS3Types() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.COPY_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.COPY_OBJECT);

        String testSrcKey = "test-json-object";
        String testDestKey = "test-json-object-copy-2";

        final PutObjectResponse[] out = {null};
        final Throwable[] err = {null};

        // copy from source to destination
        s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC, testSrcKey, S3TypeEnum.EPHEMERAL, testDestKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result
        Assert.assertNull(err[0]);

        // check if object exists at destination
        final Boolean[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.EPHEMERAL, testDestKey)
                .doOnSuccess(exists -> {
                    out2[0] = exists;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);       // expecting the result to be true
        Assert.assertTrue(out2[0]);
        Assert.assertNull(err2[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.COPY_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testCopyObject_srcObjectDoesnotExist() throws WvClientException {
        String testSrcKey = "test-json-object-that-doesnot-exist";
        String testDestKey = "test-json-object-that-doesnot-exist-copy";

        final PutObjectResponse[] out = {null};
        final Throwable[] err = {null};

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.COPY_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.COPY_OBJECT);

        // copy from source to destination
        long previousErrorCounts = getErrorCounts(NotFoundException.class, "404");
        s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC, testSrcKey, S3TypeEnum.EPHEMERAL, testDestKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(err[0]);       // expecting the error

        // verify metrics
        verifyMetrics(S3MetricsEnum.COPY_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(NotFoundException.class, "404", previousErrorCounts, 1);
    }

    @Test
    public void testCopyPresignedURLObject() throws Exception {

        String sourcePresignedUrl = "https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com/dynamic/default/s3qa-test/123xyz?AWSAccessKeyId=ASIA4PSPCSVGAUCL2RIN&Signature=jQorRnovtUP%2BnWuqzgLIE4ZBjpo%3D&x-amz-security-token=FwoGZXIvYXdzEE8aDF%2FLWqXhU6CyNakrOSKGAa6NodFoq1BKFWOfmUsIJ3n9mB0JeUXb08lx4E4u335Z%2FqhVU%2F0Nu%2FFKxjt9Q91sZ7LoYBm5wQFCnXepGTypVHjZVu0BrhDz7hjltntH2E%2BKCv6QHR3gsbTJhPyLxYZFxNQnr7XrtxD6OY8y56YzPrdhPUslezqFqm9soUwFegMvS7m1nWp3KN60hoAGMig54GNj4kPssqH%2FQlxZCY%2FJLbr%2F8WsJKBpo%2FfncBusR7CIfztUoBjHj&Expires=1610739535";
        S3TypeEnum destinationS3Type = S3TypeEnum.DYNAMIC;
        String destinationKeyRelative = "test-json-object";

        PowerMockito.doReturn(Single.just(PutObjectResponse.builder()
                .eTag("eTag")
                .serverSideEncryption(ServerSideEncryption.AES256)
                .build()))
                .when(s3ClientRxUnderTest, "copyPresignedURLObject", Mockito.anyString(), Mockito.any(), Mockito.anyString());

        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, destinationS3Type, destinationKeyRelative)
                .doOnSuccess(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.eTag());
                    Assert.assertNotNull(putObjectResponse.serverSideEncryption());
                    Assert.assertEquals(ServerSideEncryption.AES256, putObjectResponse.serverSideEncryption());
                })
                .doOnError(throwable -> {
                    throwable.printStackTrace();
                    Assert.fail("Failed to copy the presigned url object, error = " + throwable.getMessage());
                }).test().awaitCount(1).assertNoErrors();

        // try to get the metadata and verify the ownerId value
        s3ClientRxUnderTest.getMetadata(destinationS3Type, destinationKeyRelative)
                .doOnSuccess(metadata -> {
                    Assert.assertTrue(metadata.containsKey("ownerId"));
                    Assert.assertEquals(ownerId, metadata.get("ownerId"));
                })
                .doOnError(throwable -> {
                    throwable.printStackTrace();
                }).test().awaitCount(1).assertNoErrors();

        // try to get the metadata of the copied object
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(destinationS3Type, destinationKeyRelative)
                .map(bytes -> bytes)
                .isEmpty()
                .map(empty -> {
                    if (empty) {
                        Assert.fail("Shouldn't be empty");
                    }
                    return empty;
                })
                .doOnError(throwable -> {
                    throwable.printStackTrace();
                }).test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testDoesObjectExist() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.DOES_OBJECT_EXISTS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.DOES_OBJECT_EXISTS);

        String testKey = "test-json-object";

        final Boolean[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(exists -> {
                    out[0] = exists;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result to be true
        Assert.assertTrue(out[0]);
        Assert.assertNull(err[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.DOES_OBJECT_EXISTS, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testDoesObjectExist_InvalidKey() {
        String testKey = "testDoesObjectExist_InvalidKey";

        final Boolean[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(exists -> {
                    out[0] = exists;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result to be false
        Assert.assertFalse(out[0]);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testDoesObjectExist_EmptyKey() {
        String testKey = "";

        final Boolean[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(exists -> {
                    out[0] = exists;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result to be false
        Assert.assertFalse(out[0]);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testDoesObjectExist_NullKey() {
        String testKey = null;

        final Boolean[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(exists -> {
                    out[0] = exists;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result to be false
        Assert.assertFalse(out[0]);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testGetModeledObject() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_MODELED_OBJECT);

        String testKey = "test-json-object";

        // try to get the object
        final JsonObject[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result
        Assert.assertNull(err[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetModeledObject_InvalidKey() {
        String testKey = "testGetModeledObject_InvalidKey";

        // try to get object -> expected to fail (key not found)
        final JsonObject[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNull(err[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testGetUnmodeledObjectAsBytes() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES);

        String testKey = "test-bytes";

        // try to get the object
        final byte[][] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);           // expecting the result
        Assert.assertNull(err[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetUnmodeledObjectAsBytes_InvalidKey() throws Exception {

        String testKey = "testGetUnmodeledObjectAsBytes_InvalidKey";

        // try to get the object -> expected to fail (key not found)
        final byte[][] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNull(err[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testGetMetadata() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_METADATA);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_METADATA);

        String testKey = "test-json-object";

        // try to get the metadata
        final Object[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(metadata -> {
                    out[0] = metadata;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);           // expecting the result
        Assert.assertNull(err[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_METADATA, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetMetadata_InvalidKey() throws Exception {
        String testKey = "testGetMetadata_InvalidKey";

        // try to get the metadata -> expected to return null (invalid key)
        final Object[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(metadata -> {
                    out[0] = metadata;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNull(err[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testGetTags() throws Exception {

        String testKey = "test-json-object";

        ArrayList<Tag> tags = new ArrayList<>();
        tags.add(Tag.builder().key("test-tag-1").value("test-tag-value-1").build());
        tags.add(Tag.builder().key("test-tag-2").value("test-tag-value-2").build());

        String bucket = "devkubvir-devtest03-dnp-dynamic";
        String fullKey = String.join("/",
                S3TypeEnum.DYNAMIC.toString().toLowerCase(),
                dataspace,
                appName,
                PARTITION_BY_OWNER_ID + ownerId,
                testKey
        );

        PutObjectTaggingRequest request = PutObjectTaggingRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .tagging(Tagging.builder()
                        .tagSet(tags)
                        .build())
                .build();

        try {
            awsAsyncS3Client.putObjectTagging(request).get();
        } catch (Exception e) {
            Assert.fail("Failed to put tags to testObject in testGetTags");
        }

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_TAGS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_TAGS);

        // try to get the tags
        final Object[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getTags(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(result -> {
                    out[0] = result;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);           // expecting the result
        Assert.assertEquals("Got invalid number of tags", 2, ((Map) out[0]).size());
        tags.forEach(tag -> {
            Map outTags = ((Map) out[0]);
            Assert.assertTrue(outTags.containsKey(tag.key()));
            Assert.assertEquals(tag.value(), outTags.get(tag.key()));
        });
        Assert.assertNull(err[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_TAGS, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetTags_InvalidKey() throws Exception {
        String testKey = "testGetTags_InvalidKey";

        // try to get the tags -> expected to return empty (key not found)
        final Object[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getTags(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(tags -> {
                    out[0] = tags;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNull(err[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testPutAndGetModeledData() throws Exception {

        String testKey = "testPutAndGetModeledData";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        //To turn off the cache
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // get the object
        final JsonObject[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // must contain all the metadata attributes
        Assert.assertTrue(out2[0].containsKey("schemaId"));
        Assert.assertTrue(out2[0].containsKey("schemaVersion"));
        Assert.assertTrue(out2[0].containsKey("dataVersion"));
        Assert.assertTrue(out2[0].containsKey("description"));

        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertTrue(response.containsKey(BaseWorldviewClient.LAST_UPDATED_DATE_TIME));
                    Assert.assertTrue(response.containsKey(BaseWorldviewClient.LAST_UPDATED_BY_USER_ID));
                }).test().awaitCount(1).assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testPutModeledObjectWithBlacklistedFileAttachment() throws Exception {
        String testKey = "testPutModeledObjectWithBlacklistedFile";
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        String blacklistedFileKey = "ShellScript";
        byte[] executableBytes = new byte[]{0x23, 0x21, 0x2F, 0x62}; // "#!/b" - shell script header (application/x-sh)

        // Put the blacklisted file to S3 STATIC bucket first and ensure it completes
        final Object[] putResult = {null};
        final Throwable[] putError = {null};
        // Put the blacklisted file to S3 first
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, blacklistedFileKey, executableBytes)
                .doOnSuccess(response -> putResult[0] = response)
                .doOnError(throwable -> putError[0] = throwable)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        Assert.assertNotNull("Put operation should succeed", putResult[0]);
        Assert.assertNull("Put operation should not have errors", putError[0]);

        // Verify the file exists before creating attachment
        boolean keyExist=s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, blacklistedFileKey)
              .blockingGet();

        // Mock the getUnmodeledObjectAsBytes call to return the executable bytes
        when(s3ClientRxUnderTest.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), eq(blacklistedFileKey)))
                .thenReturn(Maybe.just(executableBytes));

        JsonObject fileAttachment = new JsonObject()
                .put("fileName", "malicious_script")
                .put("fileExtension", "sh")
                .put("mimeType", "application/x-sh")
                .put("s3FileReference", blacklistedFileKey)
                .put("fileStatus", "UPLOADED")
                .put("fileSize", executableBytes.length);

        // Create documentDetails object with the file attachment to make isDocument = true
        JsonObject documentDetails = new JsonObject()
                .put("documentName", "Malicious Document")
                .put("fileExtension", "sh")
                .put("mimeType", "application/x-sh")
                .put("fileSize", executableBytes.length)
                .put("contentIndexStatus", "IN_PROGRESS")
                .put("document", fileAttachment.toString()); // Add the blacklisted file as document attachment

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("documentDetails", documentDetails) // This makes isDocument = true
                        .put("maliciousFile", fileAttachment) 
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        final Object[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out[0] = response;
                    Assert.fail("Must have failed, blacklisted file type");
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);

        Assert.assertNull(out[0]);
        Assert.assertNotNull(err[0]);       // expecting to fail
        Assert.assertTrue("Error should mention blacklisted file type",
                err[0].getMessage().contains("blacklisted") ||
                        err[0].getMessage().contains("not allowed") ||
                        err[0].getMessage().contains("executable") ||
                        err[0].getMessage().contains("File type is blacklisted"));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, blacklistedFileKey)
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutModeledObjectWithBlacklistedFileExtension() throws Exception {
        String testKey = "testPutModeledObjectWithBlacklistedFileExtension";
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        String blacklistedFileKey = "ShellScript";
        byte[] executableBytes = new byte[]{0x23, 0x21, 0x2F, 0x62}; // "#!/b" - shell script header (application/x-sh)

        // Put the blacklisted file to S3 STATIC bucket first and ensure it completes
        final Object[] putResult = {null};
        final Throwable[] putError = {null};
        // Put the blacklisted file to S3 first
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, blacklistedFileKey, executableBytes)
                .doOnSuccess(response -> putResult[0] = response)
                .doOnError(throwable -> putError[0] = throwable)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        Assert.assertNotNull("Put operation should succeed", putResult[0]);
        Assert.assertNull("Put operation should not have errors", putError[0]);

        // Verify the file exists before creating attachment
        boolean keyExist=s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, blacklistedFileKey)
                .blockingGet();

        // Mock the getUnmodeledObjectAsBytes call to return the executable bytes
        when(s3ClientRxUnderTest.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), eq(blacklistedFileKey)))
                .thenReturn(Maybe.just(executableBytes));

        JsonObject fileAttachment = new JsonObject()
                .put("fileName", "malicious_script.sh")
                .put("fileExtension", "sh")
                .put("mimeType", "text/plain")
                .put("s3FileReference", blacklistedFileKey)
                .put("fileStatus", "UPLOADED")
                .put("fileSize", executableBytes.length);

        // Create documentDetails object with the file attachment to make isDocument = true
        JsonObject documentDetails = new JsonObject()
                .put("documentName", "Malicious Document")
                .put("fileExtension", "sh")
                .put("mimeType", "application/pdf")
                .put("fileSize", executableBytes.length)
                .put("contentIndexStatus", "IN_PROGRESS")
                .put("document", fileAttachment.toString()); // Add the blacklisted file as document attachment

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("documentDetails", documentDetails) // This makes isDocument = true
                        .put("maliciousFile", fileAttachment)
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        final Object[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out[0] = response;
                    Assert.fail("Must have failed, blacklisted file type");
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);

        Assert.assertNull(out[0]);
        Assert.assertNotNull(err[0]);       // expecting to fail
        Assert.assertTrue("Error should mention blacklisted file type",
                err[0].getMessage().contains("blacklisted extension"));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, blacklistedFileKey)
                .test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPutModeledObjectWithLargePayload() throws Exception {
        String testKey = "testPutAndGetModeledData";

        //To turn off the cache
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

        // To create a large payload
        StringBuilder address = new StringBuilder(100000 * "123 New Street".length())
                .append("123 New Street".repeat(100000));

        // Payload size is 1.4 MB. Payload larger than 512 kb is considered as large payload
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", address.toString())
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        ArgumentCaptor<String> stringCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<DatameshPipelineManagerDataMeshFactV4> dataMeshFactCaptor = ArgumentCaptor.forClass(DatameshPipelineManagerDataMeshFactV4.class);

        PowerMockito.when(messageClientRxMock.publishFact(stringCaptor.capture(), dataMeshFactCaptor.capture()))
                .thenAnswer(invocation -> {
                    return Completable.complete();
                });

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // Assert on the fact data section populated in case if large payload
        DatameshPipelineManagerDataMeshFactV4 capturedDataMeshFact = dataMeshFactCaptor.getValue();
        var data = capturedDataMeshFact.getData();
        Assert.assertNotNull(data);
        Assert.assertEquals("CREATE", data.getActionName());
        Assert.assertNotNull("Object Presigned URL can't be null in case of large payload", data.getObjectPresignedUrl());
        Assert.assertNull("Updated object should be set as null in case of large payload", data.getUpdatedObject());

        // get the object
        final JsonObject[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // must contain all the metadata attributes
        Assert.assertTrue(out2[0].containsKey("schemaId"));
        Assert.assertTrue(out2[0].containsKey("schemaVersion"));
        Assert.assertTrue(out2[0].containsKey("dataVersion"));
        Assert.assertTrue(out2[0].containsKey("description"));
    }

    @Test
    public void testPutModeledData_InvalidJsonData() throws WvClientException {
        String testKey = "testPutModeledData_InvalidJsonData";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        JsonObject jsonObject = new JsonObject()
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
                        )
                );

        // try to put the object -> excepted to fail (invalid data)
        final Object[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out[0] = response;
                    Assert.fail("Must have failed, invalid data");
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNotNull(err[0]);       // expecting to fail

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testPutModeledData_InvalidSchemaId() throws WvClientException {
        String testKey = "testPutModeledData_InvalidSchemaId";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "invalid-user-schema.json")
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
                );

        // try to put the data -> expected to fail (schema not found)
        final Object[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out[0] = response;
                    Assert.fail("Must have failed, invalid data");
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNotNull(err[0]);       // expecting to fail

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testPutModeledData_InvalidSchemaVersion() throws WvClientException {
        String testKey = "testPutModeledData_InvalidSchemaVersion";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 10)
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
                );

        // try to put the object -> expected to fail (schema not found)
        final Object[] out = {null};
        final Throwable[] err = {null};
        long previousErrorCounts = getErrorCounts(NotFoundException.class, "404");
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out[0] = response;
                    Assert.fail("Must have failed, invalid data");
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNotNull(err[0]);       // expecting to fail

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(NotFoundException.class, "404", previousErrorCounts, 1);
    }

    @Test
    public void testPutAndGetModeledData_ExtendedSchema() throws WvClientException {
        String testKey = "testPutAndGetModeledData_ExtendedSchema";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema-ext.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("ext-email", "donald@duck.com")
                        .put("address", new JsonObject()
                                .put("ext-doorNumber", "10A")
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // get the object
        final JsonObject[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // must contain all the metadata attributes
        Assert.assertTrue(out2[0].containsKey("schemaId"));
        Assert.assertTrue(out2[0].containsKey("schemaVersion"));
        Assert.assertTrue(out2[0].containsKey("dataVersion"));
        Assert.assertTrue(out2[0].containsKey("description"));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testPutModeledData_ExtendedSchema_InvalidData() throws WvClientException {
        String testKey = "testPutModeledData_ExtendedSchema_InvalidData";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema-ext.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        // put the object   -> should fail as the validation against the extended schema will fail
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.fail();
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out1[0]);
        Assert.assertNotNull(err1[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testPutAndGetUnmodeledData() throws Exception {
        String testKey = "testPutAndGetUnmodeledData";
        byte[] bytes = "test data".getBytes();

        Map<String, String> metadata = new HashMap<>();
        metadata.put("myCustomAttribute", "myCustomValue");
        S3Options s3Options = S3Options.builder().withMetadataForUnmodeledObject(metadata).build();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES);

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, bytes, s3Options)
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // get the object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES, previousCounterValues, previousTimerValues, 1, 0);

        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertTrue(response.containsKey(BaseWorldviewClient.LAST_UPDATED_DATE_TIME));
                    Assert.assertTrue(response.containsKey(BaseWorldviewClient.LAST_UPDATED_BY_USER_ID));
                    Assert.assertTrue(response.containsKey(BaseWorldviewClient.CONTEXTUAL_OWNER_ID));
                    Assert.assertEquals(response.get(BaseWorldviewClient.CONTEXTUAL_OWNER_ID), contextualOwnerId);
                }).test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testUpdateAndGetModeledData() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);

        String testKey = "test-json-object";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("firstName", "New Mickey")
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

        // update the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // try to get the updated object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);      // expecting the result
        Assert.assertNull(err2[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testUpdateModeledData_MultiVersionSchema() throws Exception {
        String testKey = "test-json-object";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);

        // same schema version
        JsonObject jsonObjectV1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("firstName", "New Mickey")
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

        // try to update the object with the same schema version 1
        final Object[] out0 = {null};
        final Throwable[] err0 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out0[0] = response;
                })
                .doOnError(throwable -> {
                    err0[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out0[0]);          // expecting the result
        Assert.assertNull(err0[0]);

        // higher schema version
        JsonObject jsonObjectV2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 2)
                .put("data", new JsonObject()
                        .put("firstName", "New Mickey")
                        .put("lastName", "Mouse")
                        .put("phone", "1234567890")
                        .put("email", "micky@mouse.com")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        // try to update the object with schema version 2
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV2, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);          // expecting the result
        Assert.assertNull(err1[0]);

        long previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        // try to update the object with schema version 1 (must fail - cannot update to a lower version of the schema)
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);             // expecting to fail

        JsonObject jsonObjectV2WithInvalidSchemaId = new JsonObject()
                .put("schemaId", "invalid-user-schema.json")
                .put("schemaVersion", 2)
                .put("data", new JsonObject()
                        .put("firstName", "New Mickey")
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

        // try to update the object with different schemaId (must fail)
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV2WithInvalidSchemaId, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out3[0] = response;
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out3[0]);
        Assert.assertNotNull(err3[0]);             // expecting to fail

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_MODELED_OBJECT, previousCounterValues, previousTimerValues, 2, 2);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 2);
    }

    @Test
    public void testUpdateModeledData_InvalidJsonObject() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);

        String testKey = "test-json-object";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("firstName", "New Mickey")
                        .put("lastName", "Mouse")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                        )
                );

        // try to update the object -> expected to fail (invalid data)
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out1[0]);
        Assert.assertNotNull(err1[0]);      // expecting to fail

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testUpdateModeledData_InvalidKey() throws Exception {
        String testKey = "testUpdateModeledData_InvalidKey";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("firstName", "New Mickey")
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

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);

        // try to update the object -> expected to fail (invalid key)
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out1[0]);
        Assert.assertNotNull(err1[0]);      // expecting to fail

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 2);
    }

    @Test
    public void testPutAndUpdateModeledData_ExtendedSchema() throws Exception {
        String testKey = "testPutAndUpdateModeledData_ExtendedSchema";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema-ext.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("ext-doorNumber", "10A")
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema-ext.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hi there!")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("ext-doorNumber", "20A")
                                .put("addressLine1", "456 New Street")
                                .put("addressLine2", "Suite 200")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        // update the object
        final PutObjectResponse[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testUpdateModeledData_ExtendedSchema_InvalidData() throws Exception {
        String testKey = "testUpdateModeledData_ExtendedSchema_InvalidData";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPDATE_MODELED_OBJECT);

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema-ext.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("ext-doorNumber", "10A")
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema-ext.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        // update the object   -> should fail as the validation against the extended schema will fail
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    Assert.fail();
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testUpdateAndGetUnmodeledData() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BYTES);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BYTES);

        String testKey = "test-bytes";
        byte[] bytes = new String("updated test data").getBytes();

        Map<String, String> metadata = new HashMap<>();
        metadata.put("myCustomAttribute", "myCustomValue");
        S3Options s3Options = S3Options.builder().withMetadataForUnmodeledObject(metadata).build();

        // try to update the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, bytes, s3Options)
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // try to get the updated object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BYTES, previousCounterValues, previousTimerValues, 1, 0);

        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertTrue(response.containsKey(BaseWorldviewClient.CONTEXTUAL_OWNER_ID));
                    Assert.assertEquals(response.get(BaseWorldviewClient.CONTEXTUAL_OWNER_ID), contextualOwnerId);
                }).test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testDeleteObjectWithoutS3Ownerid() {
        String testKey = "tracelink_twf/test/model/test.txt";
        try {
            s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey).blockingGet();
            Assert.fail("Did not recieve access denied exception");
        } catch (RuntimeException e) {
            Assert.assertThat(e.getLocalizedMessage(),
                    Matchers.containsString("Operation can't be performed on the restricted folder for"));
        }
    }

    @Test
    public void testDeleteObject() throws Exception {

        String testKey = "testDeleteObject";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.DELETE_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.DELETE_OBJECT);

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

        // verify metrics
        verifyMetrics(S3MetricsEnum.DELETE_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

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
            String key = "testDeleteObjects" + i;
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

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.DELETE_OBJECTS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.DELETE_OBJECTS);

        // delete the test objects
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);              // expecting the result
        Assert.assertEquals(((List) out2[0]).size(), 10);   // no of deleted keys should be 10
        Assert.assertNull(err2[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.DELETE_OBJECTS, previousCounterValues, previousTimerValues, 1, 0);

        // try to get a deleted object - expecting to fail (key not found)
        final byte[][] out3 = {null};
        final Throwable[] err3 = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0))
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
    public void testListObjects() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.LIST_OBJECTS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.LIST_OBJECTS);

        List<String> testKeys = new ArrayList<>();

        // put 10 test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-to-list/" + i;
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

        //To put 5 test objects on old path (without ownerId)
        for (int i = 0; i < 5; i++) {
            String key = "my-test-key-to-list/" + i;
            testKeys.add(key);
            String bucket = "devkubvir-devtest03-dnp-dynamic";
            putUnmodeledObjectOnOldPath(bucket, key);
        }

        // list the test objects from new & old path
        S3Options s3Options = S3Options.builder().withMaxKeysToList(15).build();
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list", s3Options)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting list objects result
        Assert.assertEquals( 15, ((ListObjectsV2Response) out2[0]).contents().size());  // no of objects should be 15
        Assert.assertNull(err2[0]);

        // list all objects when keyRelative is empty
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, null, s3Options)
                .doOnSuccess(response -> {
                    out3[0] = response;
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out3[0]);          // expecting list objects result
        Assert.assertEquals( 15, ((ListObjectsV2Response) out3[0]).contents().size());  // no of objects should be 15
        Assert.assertNull(err3[0]);

        // when maxKeysToList is not set in S3Options
        S3Options s3Options4 = S3Options.builder().build();
        final Object[] out4 = {null};
        final Throwable[] err4 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list", s3Options4)
                .doOnSuccess(response -> {
                    out4[0] = response;
                })
                .doOnError(throwable -> {
                    err4[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out4[0]);          // expecting list objects result
        Assert.assertEquals( 15, ((ListObjectsV2Response) out4[0]).contents().size());  // no of objects should be 15
        Assert.assertNull(err4[0]);

        long previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        // when maxKeysToList in S3Options is set an invalid value
        S3Options s3Options5 = S3Options.builder().withMaxKeysToList(-1).build();
        final Object[] out5 = {null};
        final Throwable[] err5 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list", s3Options5)
                .doOnSuccess(response -> {
                    out5[0] = response;
                })
                .doOnError(throwable -> {
                    err5[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out5[0]);
        Assert.assertNotNull(err5[0]);  // expecting to throw exception
        Assert.assertTrue(err5[0].getMessage().contains("Invalid maxKeysToList passed in S3Options"));

        // when maxKeysToList in S3Options is set an invalid value
        S3Options s3Options6 = S3Options.builder().withMaxKeysToList(1001).build();
        final Object[] out6 = {null};
        final Throwable[] err6 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list", s3Options6)
                .doOnSuccess(response -> {
                    out6[0] = response;
                })
                .doOnError(throwable -> {
                    err6[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out6[0]);
        Assert.assertNotNull(err6[0]);  // expecting to throw exception
        Assert.assertTrue(err6[0].getMessage().contains("Invalid maxKeysToList passed in S3Options"));


        // Fetch all keys from new path and verify the return token should be transition token
        S3Options s3Options7 = S3Options.builder().withMaxKeysToList(10).build();
        final Object[] out7 = {null};
        final Throwable[] err7 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list", s3Options7)
                .doOnSuccess(response -> {
                    out7[0] = response;
                })
                .doOnError(throwable -> {
                    err7[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out7[0]);          // expecting list objects result
        Assert.assertEquals( 10, ((ListObjectsV2Response) out7[0]).contents().size());  // no of objects should be 10
        Assert.assertEquals( S3ClientRxImpl.TRANSITION_TO_OLD_PATH_TOKEN + S3ClientRxImpl.OLD_PATH_ID,
                ((ListObjectsV2Response) out7[0]).nextContinuationToken());
        Assert.assertNull(err7[0]);

        // list the test objects from new path only
        S3Options s3Options8 = S3Options.builder().withMaxKeysToList(8).build();
        final Object[] out8 = {null};
        final Throwable[] err8 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list", s3Options8)
                .doOnSuccess(response -> {
                    out8[0] = response;
                })
                .doOnError(throwable -> {
                    err8[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out8[0]);          // expecting list objects result
        Assert.assertEquals( 8, ((ListObjectsV2Response) out8[0]).contents().size());  // no of objects should be 8
        Assert.assertNull(err8[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.LIST_OBJECTS, previousCounterValues, previousTimerValues, 5, 2);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 2);
    }

    @Test
    public void testListObjectsInBatches() throws Exception {

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS);

        List<String> testKeys = new ArrayList<>();

        // put 12 test objects
        final Object[] out = {null};
        final Throwable[] err = {null};
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-to-list-in-batches/" + i;
            testKeys.add(key);
            s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out[0] = response;
                    })
                    .doOnError(throwable -> {
                        err[0] = throwable;
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out[0]);
            Assert.assertNull(err[0]);
        }

        //To put 5 test objects on old path (without ownerId)
        for (int i = 0; i < 5; i++) {
            String key = "my-test-key-to-list-in-batches/" + i;
            testKeys.add(key);
            String bucket = "devkubvir-devtest03-dnp-dynamic";
            putUnmodeledObjectOnOldPath(bucket, key);
        }

        // list the test objects (1st batch)
        S3Options s3Options = S3Options.builder().withMaxKeysToList(5).build();
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        final String[] nextContinuationToken1 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", s3Options)
                .doOnSuccess(response -> {
                    out1[0] = response;
                    nextContinuationToken1[0] = response.nextContinuationToken();
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);          // expecting 5 objects
        Assert.assertEquals( 5, ((ListObjectsV2Response) out1[0]).contents().size());
        Assert.assertNotNull(((ListObjectsV2Response) out1[0]).nextContinuationToken());
        Assert.assertNull(err1[0]);

        // list the test objects (2nd batch)
       s3Options = S3Options.builder().withMaxKeysToList(3).build();
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final String[] nextContinuationToken2 = {null};
        s3ClientRxUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", nextContinuationToken1[0], s3Options)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    nextContinuationToken2[0] = response.nextContinuationToken();
                    response.contents().forEach(s3Object -> {
                    });
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting 5 more objects
        Assert.assertEquals( 3, ((ListObjectsV2Response) out2[0]).contents().size());
        Assert.assertNotNull(((ListObjectsV2Response) out2[0]).nextContinuationToken());
        Assert.assertNull(err2[0]);

        // list the test objects (2nd batch)
        s3Options = S3Options.builder().withMaxKeysToList(2).build();
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        final String[] nextContinuationToken3 = {null};
        s3ClientRxUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", nextContinuationToken2[0], s3Options)
                .doOnSuccess(response -> {
                    out3[0] = response;
                    nextContinuationToken3[0] = response.nextContinuationToken();
                    response.contents().forEach(s3Object -> {
                    });
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out3[0]);
        Assert.assertEquals( 2, ((ListObjectsV2Response) out3[0]).contents().size());
        Assert.assertEquals(S3ClientRxImpl.TRANSITION_TO_OLD_PATH_TOKEN + S3ClientRxImpl.OLD_PATH_ID,
                ((ListObjectsV2Response) out3[0]).nextContinuationToken()); // expecting transition token
        Assert.assertNull(err3[0]);

        // list the test objects (3nd batch)
        s3Options = S3Options.builder().withMaxKeysToList(15).build();
        final Object[] out4 = {null};
        final Throwable[] err4 = {null};
        final String[] nextContinuationToken4 = {null};
        s3ClientRxUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", nextContinuationToken3[0], s3Options)
                .doOnSuccess(response -> {
                    out4[0] = response;
                    nextContinuationToken3[0] = response.nextContinuationToken();
                    response.contents().forEach(s3Object -> {
                    });
                })
                .doOnError(throwable -> {
                    err4[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out4[0]);
        Assert.assertEquals( 5, ((ListObjectsV2Response) out4[0]).contents().size()); // expecting last 5 objects from old path
        Assert.assertNull(((ListObjectsV2Response) out4[0]).nextContinuationToken());
        Assert.assertNull(err4[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS, previousCounterValues, previousTimerValues, 3, 0);
    }

    /**
     * To put unmodeled s3 object on old path (without ownerId) for testing purpose
     *
     * @param bucket : S3 bucket to be used
     * @param keyRelative : S3 relative key
     */
    private void putUnmodeledObjectOnOldPath(String bucket, String keyRelative) {
        String fullKey = String.join("/",
                S3TypeEnum.DYNAMIC.toString().toLowerCase(),
                dataspace,
                appName,
                keyRelative
        );

        String data = "Simple test data";
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey)
                .contentLength((long) data.getBytes().length)
                .contentEncoding("application/octet-stream");

        try {
            // build and execute the request
            PutObjectRequest request = builderRequest.build();
            PutObjectResponse putObjectResponse = awsAsyncS3Client.putObject(request, AsyncRequestBody.fromBytes(data.getBytes())).get();

        } catch (Exception e) {
            Assert.fail("Failed to put tags to testObject in testGetTags");
        }
    }

    @Test
    public void testListObjectsInEmptyBucket() {

        // list the test objects
        S3Options s3Options = S3Options.builder().withMaxKeysToList(10).build();
        final Object[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-empty-bucket", s3Options)
                .doOnSuccess(response -> {
                    out[0] = response;
                    response.contents().forEach(s3Object -> {
                    });
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);           // expecting no objects
        Assert.assertEquals(((ListObjectsV2Response) out[0]).contents().size(), 0);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        // get previous metrics
        var previousCounterValues_CreateMultiPart = getCounterValues(S3MetricsEnum.CREATE_MULTIPART_UPLOAD);
        var previousTimerValues_CreateMultiPart = getTimerValues(S3MetricsEnum.CREATE_MULTIPART_UPLOAD);
        var previousCounterValues_UploadPart = getCounterValues(S3MetricsEnum.UPLOAD_PART);
        var previousTimerValues_UploadPart = getTimerValues(S3MetricsEnum.UPLOAD_PART);
        var previousCounterValues_CompletePart = getCounterValues(S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD);
        var previousTimerValues_CompletePart = getTimerValues(S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD);

        CreateMultipartUploadResponse[] out = {null};
        Throwable[] err = {null};
        Single<CreateMultipartUploadResponse> start = s3ClientRxUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        start.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        String uploadId = out[0].uploadId();
        assertNotNull(uploadId);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        CompletedPart[] completedPart = {null};
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Single<CompletedPart> part1 = s3ClientRxUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        part1.doOnSuccess(m -> completedPart[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        completedParts.add(completedPart[0]);

        //upload part 2
        ByteBuffer part2ByteBuffer = ByteBuffer.wrap(bytesPart2);
        Single<CompletedPart> part2 = s3ClientRxUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part2ByteBuffer, 2, uploadId);
        part2.doOnSuccess(m -> completedPart[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        completedParts.add(completedPart[0]);

        //mark completion
        CompleteMultipartUploadResponse[] completeMultipartUploadResponse = {null};
        Single<CompleteMultipartUploadResponse> lastStep = s3ClientRxUnderTest.completeMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), completedParts, uploadId);
        lastStep.doOnSuccess(m -> completeMultipartUploadResponse[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);

        // verify metrics
        verifyMetrics(S3MetricsEnum.CREATE_MULTIPART_UPLOAD, previousCounterValues_CreateMultiPart, previousTimerValues_CreateMultiPart, 1, 0);
        verifyMetrics(S3MetricsEnum.UPLOAD_PART, previousCounterValues_UploadPart, previousTimerValues_UploadPart, 2, 0);
        verifyMetrics(S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD, previousCounterValues_CompletePart, previousTimerValues_CompletePart, 1, 0);
    }

    @Test
    public void testAbortMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        // get previous metrics
        var previousCounterValues_CreateMultiPart = getCounterValues(S3MetricsEnum.CREATE_MULTIPART_UPLOAD);
        var previousTimerValues_CreateMultiPart = getTimerValues(S3MetricsEnum.CREATE_MULTIPART_UPLOAD);
        var previousCounterValues_UploadPart = getCounterValues(S3MetricsEnum.UPLOAD_PART);
        var previousTimerValues_UploadPart = getTimerValues(S3MetricsEnum.UPLOAD_PART);
        var previousCounterValues_AbortPart = getCounterValues(S3MetricsEnum.ABORT_MULTIPART_UPLOAD);
        var previousTimerValues_AbortPart = getTimerValues(S3MetricsEnum.ABORT_MULTIPART_UPLOAD);

        CreateMultipartUploadResponse[] out = {null};
        Throwable[] err = {null};
        Single<CreateMultipartUploadResponse> start = s3ClientRxUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        start.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        String uploadId = out[0].uploadId();
        assertNotNull(uploadId);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        CompletedPart[] completedPart = {null};
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Single<CompletedPart> part1 = s3ClientRxUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        part1.doOnSuccess(m -> completedPart[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        completedParts.add(completedPart[0]);

        //now abort the upload
        AbortMultipartUploadResponse[] abortMultipartUploadResponse = {null};
        Single<AbortMultipartUploadResponse> single = s3ClientRxUnderTest.abortMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), uploadId);
        single.doOnSuccess(m -> abortMultipartUploadResponse[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertEquals(204, abortMultipartUploadResponse[0].sdkHttpResponse().statusCode());

        // verify metrics
        verifyMetrics(S3MetricsEnum.CREATE_MULTIPART_UPLOAD, previousCounterValues_CreateMultiPart, previousTimerValues_CreateMultiPart, 1, 0);
        verifyMetrics(S3MetricsEnum.UPLOAD_PART, previousCounterValues_UploadPart, previousTimerValues_UploadPart, 1, 0);
        verifyMetrics(S3MetricsEnum.ABORT_MULTIPART_UPLOAD, previousCounterValues_AbortPart, previousTimerValues_AbortPart, 1, 0);
    }

    // helpers
    public PutObjectResponse putObjectForTesting(byte[] bytes, S3Options s3Options, String keySuffix) {
        final PutObjectResponse[] out = {null};
        final Throwable[] err = {null};
        Single<PutObjectResponse> single = s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testName.getMethodName() + keySuffix, bytes, s3Options);
        single.doOnSuccess(jo -> out[0] = jo)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertNull(err[0]);
        Assert.assertEquals(200, out[0].sdkHttpResponse().statusCode());
        return out[0];
    }

    public PutObjectResponse putObjectForTesting(byte[] bytes, S3Options s3Options) {
        return putObjectForTesting(bytes, s3Options, "");
    }

    @Test
    public void testPutUpdateAndGetUnmodeledObjectAsBase64Encoded() throws Exception {
        final String[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        String testKey = "test-image-2";
        byte[] testByteArray = new String("Hello World!").getBytes();
        String testBase64Encoded = Base64.getEncoder().encodeToString(testByteArray);
        S3Options s3Options = S3Options.builder().withCustomFilenameForDownload("hello_world.txt").build();
        s3ClientRxUnderTest.putUnmodeledObjectAsBase64Encoded(S3TypeEnum.DYNAMIC,testKey,testBase64Encoded,s3Options)
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    byte[] updatedByteArray = new String("Hello Universe!").getBytes();
                    String updatedBase64Encoded = Base64.getEncoder().encodeToString(updatedByteArray);
                    return s3ClientRxUnderTest.updateUnmodeledObjectAsBase64Encoded(
                            S3TypeEnum.DYNAMIC,testKey,updatedBase64Encoded,s3Options).blockingGet();
                }).map(putObjectResponseSingle -> {
                    Assert.assertNotNull(putObjectResponseSingle);
                    return s3ClientRxUnderTest.getUnmodeledObjectAsBase64Encoded(S3TypeEnum.DYNAMIC,testKey,s3Options)
                            .blockingGet();

                }).map( stringResponse ->{
                    Assert.assertNotNull(stringResponse);
                    out[0]=stringResponse;
                    return 0;
                    })
                .test().awaitCount(1).assertNoErrors();

        Assert.assertNotNull(out[0]);           // expecting the result
        Assert.assertNull(err[0]);
    }

    @Test
    public void testIncorrectProcessNetworkIdIncopyPresignedURLObject1() {
        String sourcePresignedUrl = "https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com/dynamic/default/s3qa-test/123xyz?AWSAccessKeyId=ASIA4PSPCSVGAUCL2RIN&Signature=jQorRnovtUP%2BnWuqzgLIE4ZBjpo%3D&x-amz-security-token=FwoGZXIvYXdzEE8aDF%2FLWqXhU6CyNakrOSKGAa6NodFoq1BKFWOfmUsIJ3n9mB0JeUXb08lx4E4u335Z%2FqhVU%2F0Nu%2FFKxjt9Q91sZ7LoYBm5wQFCnXepGTypVHjZVu0BrhDz7hjltntH2E%2BKCv6QHR3gsbTJhPyLxYZFxNQnr7XrtxD6OY8y56YzPrdhPUslezqFqm9soUwFegMvS7m1nWp3KN60hoAGMig54GNj4kPssqH%2FQlxZCY%2FJLbr%2F8WsJKBpo%2FfncBusR7CIfztUoBjHj&Expires=1610739535";
        S3TypeEnum destinationS3Type = S3TypeEnum.DYNAMIC;
        String destinationKeyRelative = "test-json-object";
        String processNetworkId = "A9e519930-9bd1-11eb-ac73-0242ac110012";
        Throwable[] err = {null};

        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl,
                destinationS3Type,
                destinationKeyRelative,
                processNetworkId)
                .doOnError((throwable -> {
                    err[0] = throwable;
                })).test().awaitCount(1);

        assertNotNull(err[0]);

    }

    @Test
    public void testIncorrectProcessNetworkIdIncopyPresignedURLObject2() {
        String sourcePresignedUrl = "https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com/dynamic/default/s3qa-test/123xyz?AWSAccessKeyId=ASIA4PSPCSVGAUCL2RIN&Signature=jQorRnovtUP%2BnWuqzgLIE4ZBjpo%3D&x-amz-security-token=FwoGZXIvYXdzEE8aDF%2FLWqXhU6CyNakrOSKGAa6NodFoq1BKFWOfmUsIJ3n9mB0JeUXb08lx4E4u335Z%2FqhVU%2F0Nu%2FFKxjt9Q91sZ7LoYBm5wQFCnXepGTypVHjZVu0BrhDz7hjltntH2E%2BKCv6QHR3gsbTJhPyLxYZFxNQnr7XrtxD6OY8y56YzPrdhPUslezqFqm9soUwFegMvS7m1nWp3KN60hoAGMig54GNj4kPssqH%2FQlxZCY%2FJLbr%2F8WsJKBpo%2FfncBusR7CIfztUoBjHj&Expires=1610739535";
        S3TypeEnum destinationS3Type = S3TypeEnum.DYNAMIC;
        String destinationKeyRelative = "test-json-object";
        String processNetworkId = "abc";
        Throwable[] err = {null};

        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl,
                destinationS3Type,
                destinationKeyRelative,
                processNetworkId)
                .doOnError((throwable -> {
                    err[0] = throwable;
                })).test().awaitCount(1);

        assertNotNull(err[0]);
    }

    @Test
    public void testProcessPipelineRequestWithNoSubType() throws Exception {

        String testKey = "testPutAndGetModeledData";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();
        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        Mockito.when(tokenClientMock.getAgentId()).thenReturn(agentId);
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);
        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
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
                cacheAdapterMock,
                dnpContextRxMock,
                Mockito.mock(S3ClientOwner.class)) {
        };

        S3ClientRxImpl mock = PowerMockito.spy(s3ClientRx);
        PipelineRequestContext pipelineRequestContext = mock.preparePipelineRequestContext(testKey, jsonObject, null, FactGenerator.Action.CREATE, testKey, "solutionID").blockingGet();
        PowerMockito.doCallRealMethod().when(mock, "processPipelineRequest" ,anyString(), any(), any(), any(), any(), any());
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        String model = ResourceUtils.loadResource("s3/models/test-model.json");
        customization.setModel(model);

        Class<BaseS3Client> clazz = BaseS3Client.class;
        Method retrieveItems = clazz.getDeclaredMethod("processPipelineRequest",String.class, JsonObject.class, FactGenerator.Action.class, TLCustomizationCache.Customization.class, PipelineRequestContext.class);
        retrieveItems.setAccessible(true);
         Object result = retrieveItems.invoke(mock,testKey, jsonObject, null, FactGenerator.Action.CREATE, customization, pipelineRequestContext);
        Object list = ((SingleObserveOn) result).blockingGet();
        List<PipelineRequestContext> pack = ((PipelineRequestContextPack) list).getPipelineRequestContextList();
        assertEquals(null ,pack.get(0).getSubType());
    }

    @Test
    public void testProcessPipelineRequestWithValidSubType() throws Exception {

        String testKey = "testPutAndGetModeledData";

        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("subType", "validSubType")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();
        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        Mockito.when(tokenClientMock.getAgentId()).thenReturn(agentId);
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);
        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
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
                cacheAdapterMock,
                dnpContextRxMock,
                Mockito.mock(S3ClientOwner.class)) {
        };

        S3ClientRxImpl mock = PowerMockito.spy(s3ClientRx);
        PipelineRequestContext pipelineRequestContext = mock.preparePipelineRequestContext(testKey, jsonObject2, null, FactGenerator.Action.CREATE, testKey, "solutionID").blockingGet();
        PowerMockito.doCallRealMethod().when(mock, "processPipelineRequest" ,anyString(), any(), any(), any(), any(), any());
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        String model = ResourceUtils.loadResource("s3/models/test-model.json");
        customization.setModel(model);

        Class<BaseS3Client> clazz = BaseS3Client.class;
        Method retrieveItems = clazz.getDeclaredMethod("processPipelineRequest",String.class, JsonObject.class, FactGenerator.Action.class, TLCustomizationCache.Customization.class, PipelineRequestContext.class);
        retrieveItems.setAccessible(true);
        Object result = retrieveItems.invoke(mock,testKey, jsonObject2, null, FactGenerator.Action.CREATE, customization, pipelineRequestContext);
        Object list = ((SingleObserveOn) result).blockingGet();
        List<PipelineRequestContext> pack = ((PipelineRequestContextPack) list).getPipelineRequestContextList();
        assertEquals(pack.get(0).getSubType(),"validSubType");
    }

    @Test
    public void testProcessPipelineRequestWithEmptySubType() throws Exception {

        String testKey = "testPutAndGetModeledData";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("subType", "")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();
        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        Mockito.when(tokenClientMock.getAgentId()).thenReturn(agentId);
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);
        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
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
                cacheAdapterMock,
                dnpContextRxMock,
                Mockito.mock(S3ClientOwner.class)) {
        };

        S3ClientRxImpl mock = PowerMockito.spy(s3ClientRx);
//        PowerMockito.when(mock.preparePipelineRequestContext(anyString(), any(), any(), any())).thenCallRealMethod();
        PipelineRequestContext pipelineRequestContext = mock.preparePipelineRequestContext(testKey, jsonObject, null, FactGenerator.Action.CREATE, testKey, "solutionID").blockingGet();
        PowerMockito.doCallRealMethod().when(mock, "processPipelineRequest" ,anyString(), any(), any(), any(), any(), any());
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        String model = ResourceUtils.loadResource("s3/models/test-model.json");
        customization.setModel(model);

        Class<BaseS3Client> clazz = BaseS3Client.class;
        Method retrieveItems = clazz.getDeclaredMethod("processPipelineRequest",String.class, JsonObject.class, FactGenerator.Action.class, TLCustomizationCache.Customization.class, PipelineRequestContext.class);
        retrieveItems.setAccessible(true);
        Object result = retrieveItems.invoke(mock,testKey, jsonObject, null, FactGenerator.Action.CREATE, customization, pipelineRequestContext);
        Object list = ((SingleObserveOn) result).blockingGet();
        List<PipelineRequestContext> pack = ((PipelineRequestContextPack) list).getPipelineRequestContextList();
        assertEquals("", pack.get(0).getSubType());
    }

    @Test
    public void testProcessPipelineRequestWithSubTypeBlankSpaces() throws Exception {

        String testKey = "testPutAndGetModeledData";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("subType", "  ")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();
        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        Mockito.when(tokenClientMock.getAgentId()).thenReturn(agentId);
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);
        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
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
                cacheAdapterMock,
                dnpContextRxMock,
                Mockito.mock(S3ClientOwner.class)) {
        };

        S3ClientRxImpl mock = PowerMockito.spy(s3ClientRx);
//        PowerMockito.when(mock.preparePipelineRequestContext(anyString(), any(), any(), any())).thenCallRealMethod();
        PipelineRequestContext pipelineRequestContext = mock.preparePipelineRequestContext(testKey, jsonObject, null, FactGenerator.Action.CREATE, testKey, "solutionID").blockingGet();
        PowerMockito.doCallRealMethod().when(mock, "processPipelineRequest" ,anyString(), any(), any(), any(), any(), any());
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        String model = ResourceUtils.loadResource("s3/models/test-model.json");
        customization.setModel(model);

        Class<BaseS3Client> clazz = BaseS3Client.class;
        Method retrieveItems = clazz.getDeclaredMethod("processPipelineRequest",String.class, JsonObject.class, FactGenerator.Action.class, TLCustomizationCache.Customization.class, PipelineRequestContext.class);
        retrieveItems.setAccessible(true);
        Object result = retrieveItems.invoke(mock,testKey, jsonObject, null, FactGenerator.Action.CREATE, customization, pipelineRequestContext);
        Object list = ((SingleObserveOn) result).blockingGet();
        List<PipelineRequestContext> pack = ((PipelineRequestContextPack) list).getPipelineRequestContextList();
        assertEquals("  ",pack.get(0).getSubType());
    }

    @Test(expected = BadRequestException.class)
    public void testPreparePipelineRequestWithEmptySubTypeInRequest() throws Exception {

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();
        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        Mockito.when(tokenClientMock.getAgentId()).thenReturn(agentId);
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);
        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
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
                cacheAdapterMock,
                dnpContextRxMock,
                Mockito.mock(S3ClientOwner.class)) {
        };

        S3ClientRxImpl mock = PowerMockito.spy(s3ClientRx);

        String fullkey = "dynamic/default/s3qa-test/ownerid=27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11/Sheetal_test/s3ModeledObjects/valid-subType-13";
        JsonObject objectFromRequest = new JsonObject();
        objectFromRequest.put("schemaId", "s3qa-test:s3ClientTest");
        objectFromRequest.put("subType","");
        objectFromRequest.put("schemaVersion",4);
        objectFromRequest.put("id","101");
        objectFromRequest.put("objectTypeSchemaVersion",1);
        objectFromRequest.put("objectType","s3qa-test:s3ClientTest:v4");
        objectFromRequest.put("objectTypeSchemaSubversion",2);
        objectFromRequest.put("owningModule","tlqes3testapp");
        objectFromRequest.put("data", new JsonObject()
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
        );

        JsonObject objectFromStore = new JsonObject();
        objectFromStore.put("schemaId", "s3qa-test:s3ClientTest");
        objectFromStore.put("subType","ext_customS3ClientSubTypeTest");
        objectFromStore.put("schemaVersion",4);
        objectFromStore.put("id","101");
        objectFromStore.put("objectTypeSchemaVersion",1);
        objectFromStore.put("objectType","s3qa-test:s3ClientTest:v4");
        objectFromStore.put("objectTypeSchemaSubversion",2);
        objectFromStore.put("owningModule","tlqes3testapp");
        objectFromStore.put("data", new JsonObject()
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
        );

        final Throwable[] err1 = {null};
//    PowerMockito.when(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE)).thenCallRealMethod();
    Single.just(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE, fullkey, "solutionID"))
            .doOnError(err -> {
                contextLogger.info("Inside error");
                assertEquals(err.getMessage(), "Invalid subType=\""
                        + objectFromRequest.getString("subType")
                        + "\" for key="
                        + fullkey
                        + " : must be same as the previous one");
            });
    }

    @Test
    public void testPreparePipelineRequestWithValidSubTypeInRequest() throws Exception {

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();
        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        Mockito.when(tokenClientMock.getAgentId()).thenReturn(agentId);
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);
        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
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
                cacheAdapterMock,
                dnpContextRxMock,
                Mockito.mock(S3ClientOwner.class)) {
        };

        S3ClientRxImpl mock = PowerMockito.spy(s3ClientRx);

        String fullkey = "dynamic/default/s3qa-test/ownerid=27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11/Sheetal_test/s3ModeledObjects/valid-subType-13";
        JsonObject objectFromRequest = new JsonObject();
        objectFromRequest.put("schemaId", "s3qa-test:s3ClientTest");
        objectFromRequest.put("subType","ext_customS3ClientSubTypeTest");
        objectFromRequest.put("schemaVersion",4);
        objectFromRequest.put("id","101");
        objectFromRequest.put("objectTypeSchemaVersion",1);
        objectFromRequest.put("objectType","s3qa-test:s3ClientTest:v4");
        objectFromRequest.put("objectTypeSchemaSubversion",2);
        objectFromRequest.put("owningModule","tlqes3testapp");
        objectFromRequest.put("data", new JsonObject()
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
        );

        JsonObject objectFromStore = new JsonObject();
        objectFromStore.put("schemaId", "s3qa-test:s3ClientTest");
        objectFromStore.put("subType","ext_customS3ClientSubTypeTest");
        objectFromStore.put("schemaVersion",4);
        objectFromStore.put("id","101");
        objectFromStore.put("objectTypeSchemaVersion",1);
        objectFromStore.put("objectType","s3qa-test:s3ClientTest:v4");
        objectFromStore.put("objectTypeSchemaSubversion",2);
        objectFromStore.put("owningModule","tlqes3testapp");
        objectFromStore.put("data", new JsonObject()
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
        );

        final Throwable[] err1 = {null};
//    PowerMockito.when(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE)).thenCallRealMethod();
        Single.just(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE, fullkey, "solutionID"))
                .test()
                .assertNoErrors();
    }

    @Test(expected = BadRequestException.class)
    public void testPreparePipelineRequestWithNoSubTypeInRequest() throws Exception {

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();
        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        Mockito.when(tokenClientMock.getAgentId()).thenReturn(agentId);
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.S3);
        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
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
                cacheAdapterMock,
                dnpContextRxMock,
                null) {
        };

        S3ClientRxImpl mock = PowerMockito.spy(s3ClientRx);

        String fullkey = "dynamic/default/s3qa-test/ownerid=27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11/Sheetal_test/s3ModeledObjects/valid-subType-13";
        JsonObject objectFromRequest = new JsonObject();
        objectFromRequest.put("schemaId", "s3qa-test:s3ClientTest");
//        objectFromRequest.put("subType","ext_customS3ClientSubTypeTest");
        objectFromRequest.put("schemaVersion",4);
        objectFromRequest.put("id","101");
        objectFromRequest.put("objectTypeSchemaVersion",1);
        objectFromRequest.put("objectType","s3qa-test:s3ClientTest:v4");
        objectFromRequest.put("objectTypeSchemaSubversion",2);
        objectFromRequest.put("owningModule","tlqes3testapp");
        objectFromRequest.put("data", new JsonObject()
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
        );

        JsonObject objectFromStore = new JsonObject();
        objectFromStore.put("schemaId", "s3qa-test:s3ClientTest");
        objectFromStore.put("subType","ext_customS3ClientSubTypeTest");
        objectFromStore.put("schemaVersion",4);
        objectFromStore.put("id","101");
        objectFromStore.put("objectTypeSchemaVersion",1);
        objectFromStore.put("objectType","s3qa-test:s3ClientTest:v4");
        objectFromStore.put("objectTypeSchemaSubversion",2);
        objectFromStore.put("owningModule","tlqes3testapp");
        objectFromStore.put("data", new JsonObject()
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
        );

        final Throwable[] err1 = {null};
//    PowerMockito.when(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE)).thenCallRealMethod();
        Single.just(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE, fullkey, "solutionID"))
                .doOnError(err -> {
                    assertEquals(err.getMessage(), "Invalid subType=\""
                            + objectFromRequest.getString("subType")
                            + "\" for key="
                            + fullkey
                            + " : must be same as the previous one");
                });
    }

    @Test
    public void testPutAndGetModeledDataWithIdIsNotPresentInJson() throws Exception {

        String testKey = "testPutAndGetModeledData";
        String keyToGetData = S3TypeEnum.DYNAMIC + "#" + testKey;

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        //To turn off the cache
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // get the object
        final JsonObject[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getModeledObject(keyToGetData, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // must contain all the metadata attributes
        Assert.assertTrue(out2[0].containsKey(ID));
        Assert.assertEquals("DYNAMIC#testPutAndGetModeledData", out2[0].getString(ID));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testPutAndGetModeledDataWithIdIsEmptySpaceStringInJson() throws Exception {

        String testKey = "testPutAndGetModeledData";
        String keyToGetData = S3TypeEnum.DYNAMIC + "#" + testKey;
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        //To turn off the cache
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("id", "   ")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // get the object
        final JsonObject[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getModeledObject(keyToGetData, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // must contain all the metadata attributes
        Assert.assertEquals("DYNAMIC#testPutAndGetModeledData", out2[0].getString(ID));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testPutAndGetModeledDataWithIdIsEmptyStringInJson() throws Exception {

        String testKey = "testPutAndGetModeledData";
        String keyToGetData = S3TypeEnum.DYNAMIC + "#" + testKey;

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        //To turn off the cache
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("id", "")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // get the object
        final JsonObject[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getModeledObject(keyToGetData, null)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // must contain all the metadata attributes
        Assert.assertEquals("DYNAMIC#testPutAndGetModeledData", out2[0].getString(ID));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetModeledDataWithEmptyId() {
        String defaultId = "";
        try {
            s3ClientRxUnderTest.getModeledObject(defaultId).blockingGet();
            Assert.fail("Did not receive BadRequestException");
        } catch (RuntimeException e) {
            Assert.assertThat(e.getLocalizedMessage(),
                    Matchers.containsString("The default Id cannot be empty or null"));
        }
    }

    @Test
    public void testGetModeledDataWithIncorrectFormat() {
        String defaultId = "abc";
        try {
            s3ClientRxUnderTest.getModeledObject(defaultId).blockingGet();
            Assert.fail("Did not receive BadRequestException");
        } catch (RuntimeException e) {
            Assert.assertThat(e.getLocalizedMessage(),
                    Matchers.containsString("The default Id should be in the "
                            + "correct format: <bucket-type>#<keyRelative>"));
        }
    }

    @Test
    public void testGetModeledDataWithInvalidBucketName() {
        String defaultId = "abc";
        try {
            s3ClientRxUnderTest.getModeledObject(defaultId).blockingGet();
            Assert.fail("Did not receive BadRequestException");
        } catch (RuntimeException e) {
            Assert.assertThat(e.getLocalizedMessage(),
                    Matchers.containsString("is invalid. It can be any of"));
        }
    }

    @Test
    public void testDeleteObjectWithEmptyIdInJsonObject() throws Exception {

        String testKey = "testDeleteObject";
        String id = "DYNAMIC#"+testKey;

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.DELETE_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.DELETE_OBJECT);

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("id", "")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        // put test object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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
        s3ClientRxUnderTest.deleteModeledObject(id)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);          // expecting the result
        Assert.assertNull(err1[0]);

        // verify metrics
        verifyMetrics(S3MetricsEnum.DELETE_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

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
    public void testUpsertModeledObject() throws Exception {
        String testKey = "upsertModeledData";
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPSERT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPSERT_MODELED_OBJECT);
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );
        // put the object
        final PutObjectResponse[] putObjectOutput = {null};
        final JsonObject[] getObjectOutput = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    getObjectOutput[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(getObjectOutput[0]);
        s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    putObjectOutput[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(putObjectOutput[0]);
        Assert.assertNull(err[0]);
        // get the object
        err[0] = null;
        empty[0] = false;
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    getObjectOutput[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(getObjectOutput[0]);          // expecting the result
        Assert.assertNull(err[0]);
        putObjectOutput[0] = null;
        Assert.assertEquals(getObjectOutput[0].getString("schemaId"), "user-schema.json");
        jsonObject.put("description", "hello world1");
        s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    putObjectOutput[0] = response;
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(putObjectOutput[0]);
        Assert.assertNull(err[0]);
        getObjectOutput[0] = null;
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    getObjectOutput[0] = response;
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(getObjectOutput[0]);          // expecting the result
        Assert.assertNull(err[0]);
        Assert.assertEquals(getObjectOutput[0].getString("description"), "hello world1");
        // verify metrics
        verifyMetrics(S3MetricsEnum.UPSERT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testUpdateOptimisticLockingForMemcache() throws Exception {
        String testKey = "TestKeyForUpdate";
        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 124)
                .put("description", "hello world")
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
                );


        ExecutorService executor = Executors.newFixedThreadPool(2);

        // Define tasks for the threads
        Callable<PutObjectResponse> task1 = () -> s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                S3Options.builder()
                .withEnableOptimisticLocking(true).build()).blockingGet();

        Callable<PutObjectResponse> task2 = () -> s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject2,
                S3Options.builder()
                        .withEnableOptimisticLocking(true).build()).blockingGet();


        Future<PutObjectResponse> future1 = executor.submit(task1);
        Future<PutObjectResponse> future2 = executor.submit(task2);

        Thread.sleep(6000);

        future1.get();
        future2.get();

        executor.shutdown();
        executor.awaitTermination(1, java.util.concurrent.TimeUnit.MINUTES);
    }

    @Test
    public void testUpdateOptimisticLockingForDataVersion() {
        String testKey = "upsertModeledData";

        WvCacheConfig wvCacheConfig = mock(WvCacheConfig.class);
        when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(true);
        when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfig);
        when(cacheAdapterMock.getWvCacheConfig().isEnableS3DataCache()).thenReturn(true);

        CacheInvalidator cacheInvalidator = mock(CacheInvalidator.class);
        when(cacheAdapterMock.getCacheInvalidator()).thenReturn(cacheInvalidator);

        MemcachedClientRxImpl memcachedClientRx = mock(MemcachedClientRxImpl.class);
        when(cacheAdapterMock.getMemcachedClient()).thenReturn(memcachedClientRx);
        when(memcachedClientRx.lock(anyString(), anyInt())).thenReturn(Completable.complete());
        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world data 2")
                .put("data", new JsonObject()
                        .put("firstName", "Donald data 2")
                        .put("lastName", "Duck data 2")
                        .put("phone", "1234567890 data 2")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street data 2")
                                .put("addressLine2", "Suite 100 data 2")
                                .put("city", "Boston data 2")
                                .put("state", "Massachusetts data 2")
                                .put("country", "USA data 2")
                                .put("zip", 12345)
                        )
                );

        var res1 = s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                S3Options.builder()
                        .withEnableOptimisticLocking(false).build())
                .test()
                .assertNoErrors();


        var res2 = s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject2,
                S3Options.builder()
                        .withEnableOptimisticLocking(true).build())
                .test()
                .assertError(OptimisticLockingException.class);
    }

    @Test
    public void testUpsertOptimisticLockingForMemcache() throws Exception {
        String testKey = "upsertModeledData";
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));
        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 124)
                .put("description", "hello world data 2")
                .put("data", new JsonObject()
                        .put("firstName", "Donald data 2")
                        .put("lastName", "Duck data 2")
                        .put("phone", "1234567890 data 2")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street data 2")
                                .put("addressLine2", "Suite 100 data 2")
                                .put("city", "Boston data 2")
                                .put("state", "Massachusetts data 2")
                                .put("country", "USA data 2")
                                .put("zip", 12345)
                        )
                );

        ExecutorService executor = Executors.newFixedThreadPool(2);

        // Define tasks for the threads
        Callable<PutObjectResponse> task1 = () -> {
            return s3ClientRx.upsertModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build()).blockingGet();
        };

        Callable<PutObjectResponse> task2 = () -> {
            return s3ClientRx.upsertModeledObject(S3TypeEnum.STATIC, testKey, jsonObject2,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build()).blockingGet();
        };

        Future<PutObjectResponse> future1 = executor.submit(task1);
        Future<PutObjectResponse> future2 = executor.submit(task2);

        future1.get();
        future2.get();

        executor.shutdown();
        executor.awaitTermination(1, java.util.concurrent.TimeUnit.MINUTES);
    }

    @Test
    public void testUpsertOptimisticLockingForDataVersion() {
        String testKey = "upsertModeledData";
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));
        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world data 2")
                .put("data", new JsonObject()
                        .put("firstName", "Donald data 2")
                        .put("lastName", "Duck data 2")
                        .put("phone", "1234567890 data 2")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street data 2")
                                .put("addressLine2", "Suite 100 data 2")
                                .put("city", "Boston data 2")
                                .put("state", "Massachusetts data 2")
                                .put("country", "USA data 2")
                                .put("zip", 12345)
                        )
                );

        s3ClientRx.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build())
                .test().assertNoErrors();


        s3ClientRx.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject2,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build())
                    .test().assertError(OptimisticLockingException.class);
    }

    @Test
    public void testUpdateOptimisticLockingDataCacheEnabled() {
        String testKey = "upsertModeledData";
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(true);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(true);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));
        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        s3ClientRx.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build())
                .test().assertNoErrors();
    }

    @Test
    public void testUpdateOptimisticLockingWithStringDataVersionInPayload() {
        String testKey = "upsertModeledData";
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));
        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", "incorrect data version")
                .put("description", "hello world")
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
                );

        s3ClientRx.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build())
                    .test().assertError(BadRequestException.class);
    }

    /**
     * Verifies that updating a modeled object with optimistic locking enabled throws the expected
     * exception when lock acquisition fails.
     * <p>
     * This test exercises the {@code updateModeledObject} flow with optimistic locking enabled and
     * simulates failure scenarios during cache key locking. It verifies that a
     * {@link LockAcquisitionException} is correctly mapped to an {@link OptimisticLockingException},
     * and that any other exception type is propagated as a generic {@link DnpException}, explicitly
     * ensuring it is not treated as an optimistic locking failure.
     * </p>
     */
    @Test
    public void testUpdateOptimisticLockingOtherException() {
        String testKey = "upsertModeledData";
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);

        CacheInvalidator cacheInvalidator = mock(CacheInvalidator.class);
        when(cacheAdapterMock.getCacheInvalidator()).thenReturn(cacheInvalidator);

        MemcachedClientRxImpl memcachedClientRx = mock(MemcachedClientRxImpl.class);
        when(cacheAdapterMock.getMemcachedClient()).thenReturn(memcachedClientRx);

        CacheInvalidator.Result result1 = CacheInvalidator.Result.newInstance("key");
        result1.setSuccess(false).setThrowable(CacheExceptionUtils.toCacheException(new LockAcquisitionException("Lock acquisition exception")));
        when(cacheInvalidator.lockKey(any(MemcachedClientRx.class), anyString(), anyInt()))
                .thenReturn(Single.just(result1));

        when(cacheInvalidator.invalidateKey(any(MemcachedClientRx.class), anyString()))
                .thenReturn(Single.just(CacheInvalidator.Result.newInstance("unused")));

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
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
                );

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject,
                        S3Options.builder()
                                .withEnableOptimisticLocking(true).build())
                .test()
                // LockAcquisitionException from lockCacheKey -> expect an OptimisticLockingException
                .assertError(OptimisticLockingException.class);

        CacheInvalidator.Result result2 = CacheInvalidator.Result.newInstance("key");
        result2.setSuccess(false).setThrowable(new Exception("Other exception"));
        when(cacheInvalidator.lockKey(any(MemcachedClientRx.class), anyString(), anyInt()))
                .thenReturn(Single.just(result2));

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject,
                        S3Options.builder()
                                .withEnableOptimisticLocking(true).build())
                .test()
                // Some other Exception from lockCacheKey -> expect a miscellaneous DnpException
                .assertError(DnpException.class)
                // OptimisticLockingException extends DnpException; expect *not* an OptimisticLockingException
                .assertError(throwable -> !(throwable instanceof OptimisticLockingException));
    }

    @Test
    public void testCopyPresignedUrlRateLimit() {
        String sourcePresignedUrl = "s3_url";
        String ownerId = "owner_id";
        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>SlowDown</Code></Error>";
        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(503, new ByteArrayInputStream(body.getBytes()));
        when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, S3TypeEnum.STATIC, ownerId)
                .test()
                .assertError(S3Exception.class)
                .assertErrorMessage("Got back status 503 when attempted to read the pre-signed url object. (Service: null, Status Code: 503, Request ID: null)");
    }

    @Test
    public void testCopyPresignedUrlInternalServerError() {
        String sourcePresignedUrl = "s3_url";
        String ownerId = "owner_id";
        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>InternalServerError</Code></Error>";
        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(500, new ByteArrayInputStream(body.getBytes()));
        when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, S3TypeEnum.STATIC, ownerId)
                .test()
                .assertError(S3Exception.class)
                .assertErrorMessage("Got back status 500 when attempted to read the pre-signed url object. (Service: null, Status Code: 500, Request ID: null)");
    }

    @Test
    public void testCopyPresignedUrlNotImplemented() {
        String sourcePresignedUrl = "s3_url";
        String ownerId = "owner_id";
        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>NotImplemented</Code></Error>";
        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(501, new ByteArrayInputStream(body.getBytes()));
        when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, S3TypeEnum.STATIC, ownerId)
                .test()
                .assertError(S3Exception.class)
                .assertErrorMessage("Got back status 501 when attempted to read the pre-signed url object. (Service: null, Status Code: 501, Request ID: null)");
    }

    @Test
    public void testCopyPresignedUrlBadGateway() {
        String sourcePresignedUrl = "s3_url";
        String ownerId = "owner_id";
        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>BadGateway</Code></Error>";
        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(502, new ByteArrayInputStream(body.getBytes()));
        when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, S3TypeEnum.STATIC, ownerId)
                .test()
                .assertError(S3Exception.class)
                .assertErrorMessage("Got back status 502 when attempted to read the pre-signed url object. (Service: null, Status Code: 502, Request ID: null)");
    }

    @Test
    public void testCopyPresignedUrlGatewayTimeout() {
        String sourcePresignedUrl = "s3_url";
        String ownerId = "owner_id";
        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>GatewayTimeout</Code></Error>";
        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(504, new ByteArrayInputStream(body.getBytes()));
        when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, S3TypeEnum.STATIC, ownerId)
                .test()
                .assertError(S3Exception.class)
                .assertErrorMessage("Got back status 504 when attempted to read the pre-signed url object. (Service: null, Status Code: 504, Request ID: null)");
    }

    @Test
    public void testCopyPresignedUrlHTTPVersionNotSupported() {
        String sourcePresignedUrl = "s3_url";
        String ownerId = "owner_id";
        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>HTTPVersionNotSupported</Code></Error>";
        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(505, new ByteArrayInputStream(body.getBytes()));
        when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, S3TypeEnum.STATIC, ownerId)
                .test()
                .assertError(S3Exception.class)
                .assertErrorMessage("Got back status 505 when attempted to read the pre-signed url object. (Service: null, Status Code: 505, Request ID: null)");
    }

    @Test
    public void testCopyPresignedUrlErrorOtherThan5xx() {
        String sourcePresignedUrl = "s3_url";
        String ownerId = "owner_id";
        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code></Code></Error>";
        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(400, new ByteArrayInputStream(body.getBytes()));
        when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, S3TypeEnum.STATIC, ownerId)
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage("Got back status 400 when attempted to read the pre-signed url object.");
    }

}