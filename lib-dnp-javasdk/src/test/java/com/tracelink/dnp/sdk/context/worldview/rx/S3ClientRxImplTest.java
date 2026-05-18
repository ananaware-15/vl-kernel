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
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv6.DatameshPipelineManagerDataMeshFactV6;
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
import com.tracelink.dnp.utils.parser.JsonArray;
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
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;
import software.amazon.awssdk.services.s3.presigner.model.PresignedPutObjectRequest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

/**
 * Tests for the S3ClientRxImpl class
 */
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
    private static RedisClient redisClientMock;

    public static final String AWS_SERVICE_EXCEPTION = "aws service exception.";

    public static final String PARTITION_BY_OWNER_ID = "ownerid=";

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientUnderTest() throws Exception {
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
        ConfigurationClient mockedConfigurationClient = Mockito.mock(ConfigurationClient.class);
        Mockito.when(mockedConfigurationClient.getValue(anyString(), any(), any())).thenReturn(false);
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
        Mockito.when(messageClientRxMock.publishFact(anyString(), any())).thenReturn(Completable.complete());

        redisClientMock = Mockito.mock(RedisClient.class);
        TLRedisClient tlRedisClientMock = Mockito.mock(TLRedisClient.class);
        Mockito.when(redisClientMock.init()).thenReturn(Single.just(tlRedisClientMock));

        PowerMockito.mockStatic(TLRedisClientRegistry.class);
        TLRedisClientProvider tlRedisClientProvider = Mockito.mock(TLRedisClientProvider.class);
        PowerMockito.when(TLRedisClientRegistry.getProvider()).thenReturn(tlRedisClientProvider);
        Mockito.when(tlRedisClientProvider.getClient()).thenReturn(Single.just(tlRedisClientMock));

        disableCache();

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
        Mockito.when(worldviewClientRxMock.getRawS3Client()).thenReturn(s3ClientRxUnderTest);

        PowerMockito.doReturn(false)
                .when((BaseS3Client) unauthorizedS3ClientRxUnderTest, "hasAccess", anyString(), anyMap(), anyBoolean());
        PowerMockito.doReturn(Single.just(false))
                .when((BaseS3Client) unauthorizedS3ClientRxUnderTest, "hasAccess", any(), anyString(), anyBoolean());
        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTest, "isDeltaCalculationNeeded", any(), any());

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


        //add an object to the "dynamic" bucket
        addToBucket(S3TypeEnum.DYNAMIC)
                .assertValue(response -> Objects.nonNull(response.serverSideEncryption()))
                .assertValue(response -> Objects.equals(response.serverSideEncryption(), ServerSideEncryption.AES256));

        // add a test unmodeled object
        String testKey2 = "test-bytes";
        byte[] testByteArray = "Hello World!".getBytes();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES);

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2, testByteArray, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(Objects::nonNull)
                .assertValue(response -> Objects.nonNull(response.serverSideEncryption()))
                .assertValue(response -> Objects.equals(response.serverSideEncryption(), ServerSideEncryption.AES256));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES, previousCounterValues, previousTimerValues, 1, 0);

        //add an object to the "transfer" bucket
        addToBucket(S3TypeEnum.TRANSFER);

        //add an object to the "quarantine" bucket
        addToBucket(S3TypeEnum.QUARANTINE);
    }

    public static S3ClientRxImpl getS3ClientRxImpl() {
       return s3ClientRxUnderTest;
    }

    public static void enableCache() {
        WvCacheConfig wvCacheConfig = Mockito.mock(WvCacheConfig.class);
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(true);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfig);
        Mockito.when(cacheAdapterMock.getWvCacheConfig().isEnableS3DataCache()).thenReturn(true);

        CacheInvalidator cacheInvalidator = Mockito.mock(CacheInvalidator.class);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(cacheInvalidator);

        MemcachedClientRxImpl memcachedClientRx = Mockito.mock(MemcachedClientRxImpl.class);
        Mockito.when(cacheAdapterMock.getMemcachedClient()).thenReturn(memcachedClientRx);
        CacheInvalidator.Result result = CacheInvalidator.Result.newInstance("key");
        result.setSuccess(true);
        Mockito.when(cacheInvalidator.lockKey(any(MemcachedClientRx.class), anyString(), anyInt()))
                .thenReturn(Single.just(result));

        Mockito.when(cacheInvalidator.invalidateKey(any(MemcachedClientRx.class), anyString()))
                .thenReturn(Single.just(result));
    }

    public static void disableCache() {
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);

        NoOpCacheInvalidator cacheInvalidator = Mockito.spy(NoOpCacheInvalidator.newInstance(contextLogger));
        Mockito.when(cacheInvalidator.lockKey(any(), anyString(), anyInt())).thenReturn(Single.just(CacheInvalidator.Result.EMPTY.setSuccess(true)));
        Mockito.when(cacheInvalidator.invalidateKey(any(), anyString())).thenReturn(Single.just(CacheInvalidator.Result.EMPTY.setSuccess(true)));
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(cacheInvalidator);
    }

    private static io.reactivex.observers.TestObserver<PutObjectResponse> addToBucket(S3TypeEnum s3TypeEnum) throws Exception {

        // add a test modeled JSON object
        String testKey = "test-json-object";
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

        var testObserver = s3ClientRxUnderTest.putModeledObject(s3TypeEnum, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        return testObserver;
    }

    @Before
    public void mockTLRedisClientProvider() {
        TLRedisClient tlRedisClientMock = Mockito.mock(TLRedisClient.class);
        PowerMockito.mockStatic(TLRedisClientRegistry.class);
        TLRedisClientProvider tlRedisClientProvider = Mockito.mock(TLRedisClientProvider.class);
        PowerMockito.when(TLRedisClientRegistry.getProvider()).thenReturn(tlRedisClientProvider);
        Mockito.when(tlRedisClientProvider.getClient()).thenReturn(Single.just(tlRedisClientMock));
    }

    @Test
    public void testHeadObject() throws Exception {
        String testKey = "testHeadObject";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.HEAD_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.HEAD_OBJECT);

        // try calling HEAD on an object that does not exist yet
        s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty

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
                .flatMap(putObjectResponse -> s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey1).toSingle())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // verify the response
                .assertValue(response -> Objects.nonNull(response.eTag()))
                .assertValue(response -> Objects.nonNull(response.lastModified()))
                .assertValue(response -> Objects.nonNull(response.contentLength()))
                .assertValue(response -> Objects.nonNull(response.metadata()))
                .assertValue(response -> response.metadata().keySet().stream().allMatch(CaseUtils::isCamelCase))
                // test for createdByUserId field in metadata
                .assertValue(response -> response.metadata().containsKey(CREATED_BY_USER_ID))
                .assertValue(response -> response.metadata().get(CREATED_BY_USER_ID).equals(userId))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_BY_USER_ID))
                .assertValue(response -> response.metadata().containsKey(CREATION_DATE_TIME))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_DATE_TIME));

        // update the modeled object to test lastUpdatedUserId
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey1, jsonObject)
                .flatMap(putObjectResponse -> s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey1).toSingle())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // check the response contains metadata
                .assertValue(response -> Objects.nonNull(response.metadata()))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_BY_USER_ID))
                .assertValue(response -> response.metadata().get(LAST_UPDATED_BY_USER_ID).equals(userId))
                .assertValue(response -> response.metadata().containsKey(CREATED_BY_USER_ID))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_DATE_TIME))
                .assertValue(response -> response.metadata().containsKey(CREATION_DATE_TIME));

        // test on an unmodeled object
        String testKey2 = "testHeadObject-unmodeledObject";
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2, testKey2.getBytes())
                .flatMap(putObjectResponse -> s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey2).toSingle())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // verify the response
                .assertValue(response -> Objects.nonNull(response.eTag()))
                .assertValue(response -> Objects.nonNull(response.lastModified()))
                .assertValue(response -> Objects.nonNull(response.contentLength()))
                .assertValue(response -> Objects.nonNull(response.metadata()))
                .assertValue(response -> response.metadata().keySet().stream().allMatch(CaseUtils::isCamelCase))
                // test for createdByUserId field in metadata
                .assertValue(response -> response.metadata().containsKey(CREATED_BY_USER_ID))
                .assertValue(response -> response.metadata().get(CREATED_BY_USER_ID).equals(userId))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_BY_USER_ID))
                .assertValue(response -> response.metadata().containsKey(CREATION_DATE_TIME))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_DATE_TIME));

        // update the unmodeled object to test lastUpdatedUserId
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2)
                .flatMap(testObject -> s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2, testObject).toMaybe())
                .flatMap(putObjectResponse -> s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey2))
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // check the response contains metadata
                .assertValue(response -> Objects.nonNull(response.metadata()))
                // test for lastUpdatedByUserId field in metadata
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_BY_USER_ID))
                .assertValue(response -> response.metadata().get(LAST_UPDATED_BY_USER_ID).equals(userId))
                .assertValue(response -> response.metadata().containsKey(CREATED_BY_USER_ID))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_DATE_TIME))
                .assertValue(response -> response.metadata().containsKey(CREATION_DATE_TIME));

        // verify metrics
        verifyMetrics(S3MetricsEnum.HEAD_OBJECT, previousCounterValues, previousTimerValues, 5, 0);
    }

    @Test
    public void testHeadObject_modifiedByAgent() throws Exception {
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
                .flatMap(putObjectResponse -> s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey).toSingle())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // verify the response
                .assertValue(response -> Objects.nonNull(response.eTag()))
                .assertValue(response -> Objects.nonNull(response.lastModified()))
                .assertValue(response -> Objects.nonNull(response.contentLength()))
                .assertValue(response -> Objects.nonNull(response.metadata()))
                .assertValue(response -> response.metadata().keySet().stream().allMatch(CaseUtils::isCamelCase))
                // test for createdByAgentId field in metadata
                .assertValue(response -> response.metadata().containsKey(CREATED_BY_AGENT_ID))
                .assertValue(response -> response.metadata().get(CREATED_BY_AGENT_ID).equals(agentId))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_BY_AGENT_ID))
                .assertValue(response -> response.metadata().containsKey(CREATION_DATE_TIME))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_DATE_TIME));

        // update the modeled object to test lastUpdatedAgentId
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject)
                .flatMap(putObjectResponse -> s3ClientRxUnderTest.headObject(S3TypeEnum.DYNAMIC, testKey).toSingle())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // check the response contains metadata
                .assertValue(response -> Objects.nonNull(response.metadata()))
                // test for lastUpdatedByAgentId field in metadata
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_BY_AGENT_ID))
                .assertValue(response -> response.metadata().get(LAST_UPDATED_BY_AGENT_ID).equals(agentId))
                .assertValue(response -> response.metadata().containsKey(CREATED_BY_AGENT_ID))
                .assertValue(response -> response.metadata().containsKey(LAST_UPDATED_DATE_TIME))
                .assertValue(response -> response.metadata().containsKey(CREATION_DATE_TIME));

        // verify metrics
        verifyMetrics(S3MetricsEnum.HEAD_OBJECT, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testPutAndUpdateModeledObject_WithPartnerNodeId() {
        String testKey = "testPutAndUpdateModeledObject_WithPartnerNodeId";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put(BaseWorldviewClient.PARTNER_NETWORK_NODE_ID, partnerNodeId)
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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to update the test object with the same partnerNodeId
        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put(BaseWorldviewClient.PARTNER_NETWORK_NODE_ID, partnerNodeId)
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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to update the test object with a different partnerNodeId
        JsonObject jsonObject3 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put(BaseWorldviewClient.PARTNER_NETWORK_NODE_ID, "differentPartnerNodeId")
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
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(throwable -> throwable.getMessage().contains(BaseWorldviewClient.PARTNER_NETWORK_NODE_ID + " is immutable field and the value of this field has been set and cannot be updated"));
    }

    @Test
    public void testPutAndUpdateModeledObject_WithPartnerNodeIds() {
        String testKey = "testPutAndUpdateModeledObject_WithPartnerNodeIds";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put(BaseWorldviewClient.PARTNER_NETWORK_NODE_IDS,
                                new JsonArray(List.of("partnerNetworkNodeId1", "partnerNetworkNodeId2")))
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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to update the test object with the same partnerNodeIds
        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put(BaseWorldviewClient.PARTNER_NETWORK_NODE_IDS,
                                new JsonArray(List.of("partnerNetworkNodeId1", "partnerNetworkNodeId2")))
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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to update the test object with a different partnerNodeIds
        JsonObject jsonObject3 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put(BaseWorldviewClient.PARTNER_NETWORK_NODE_IDS,
                                new JsonArray(List.of("partnerNetworkNodeId3", "partnerNetworkNodeId4")))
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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();
    }

    @Test
    @Ignore("Ignored until PROCESS_NETWORK_ID is correctly read from JSON object data node in BaseS3Client::putObjectIntoS3 - TL-98010")
    public void testPutAndUpdateModeledObject_WithProcessNetworkId() {
        String testKey = "testPutAndUpdateModeledObject_WithProcessNetworkId";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put(BaseWorldviewClient.PROCESS_NETWORK_ID, processNetworkId)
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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to update the test object with the same processNetworkId
        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put(BaseWorldviewClient.PROCESS_NETWORK_ID, processNetworkId)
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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to update the test object with a different processNetworkId
        JsonObject jsonObject3 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put(BaseWorldviewClient.PROCESS_NETWORK_ID, "differentProcessNetworkId")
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
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(throwable -> throwable.getMessage().contains(BaseWorldviewClient.PROCESS_NETWORK_ID + " is immutable field and the value of this field has been set and cannot be updated"));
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
                .assertError(ForbiddenException.class)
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
                .assertError(NotFoundException.class)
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
                .assertValue(url -> url.startsWith("https://devkubvir-devtest03-dnp-transfer.s3.amazonaws.com"));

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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertValue(url -> url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"))
                .assertValue(url -> url.contains(contentDisposition))
                .assertValue(url -> url.contains(contentType));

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
    public void testGeneratePresignedUrlToPutObject_Authorized() throws WvClientException, URISyntaxException {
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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(url -> url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"))
                .assertValue(url -> url.split("X-Amz-SignedHeaders=").length > 1)
                .assertValue(url -> !url.split("X-Amz-SignedHeaders=")[1].contains("x-amz-server-side-encryption"));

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

        PowerMockito.mockStatic(S3Utils.class);
        PowerMockito.when(S3Utils.getURIString(any())).thenCallRealMethod();

        s3ClientRxUnderTest.generatePresignedUrl(request2)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(url -> url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));

        ArgumentCaptor<PresignedPutObjectRequest> presignedRequestCaptor = ArgumentCaptor.forClass(PresignedPutObjectRequest.class);
        PowerMockito.verifyStatic(S3Utils.class);
        S3Utils.getURIString(presignedRequestCaptor.capture());

        PresignedPutObjectRequest presignedRequest = presignedRequestCaptor.getValue();
        assertEquals(contentDisposition, presignedRequest.signedHeaders().get("content-disposition").get(0));
        assertEquals(contentType, presignedRequest.signedHeaders().get("content-type").get(0));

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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(url -> url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"))
                .assertValue(url -> url.split("X-Amz-SignedHeaders=").length > 1)
                .assertValue(url -> url.split("X-Amz-SignedHeaders=")[1].contains("x-amz-server-side-encryption"));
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
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(url -> url.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"))
                .assertValue(url -> new URI(url).getQuery().contains(responseContentDisposition));
    }

    @Test
    public void testCopyObject_betweenPath() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.COPY_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.COPY_OBJECT);

        String testSrcKey = "test-json-object";
        String testDestKey = "test-json-object-copy-1";

        // copy from source to destination
        s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC, testSrcKey, S3TypeEnum.DYNAMIC, testDestKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> Objects.nonNull(response.serverSideEncryption()))
                .assertValue(response -> response.serverSideEncryption() == ServerSideEncryption.AES256);

        // verify metrics
        verifyMetrics(S3MetricsEnum.COPY_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        // check if object exists at destination
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testDestKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testCopyObject_betweenS3Types() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.COPY_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.COPY_OBJECT);

        String testSrcKey = "test-json-object";
        String testDestKey = "test-json-object-copy-2";

        // copy from source to destination
        s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC, testSrcKey, S3TypeEnum.EPHEMERAL, testDestKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // check if object exists at destination
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.EPHEMERAL, testDestKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);

        // verify metrics
        verifyMetrics(S3MetricsEnum.COPY_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testCopyObject_srcObjectDoesnotExist() throws WvClientException {
        String testSrcKey = "test-json-object-that-doesnot-exist";
        String testDestKey = "test-json-object-that-doesnot-exist-copy";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.COPY_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.COPY_OBJECT);

        // copy from source to destination
        long previousErrorCounts = getErrorCounts(NotFoundException.class, "404");
        s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC, testSrcKey, S3TypeEnum.EPHEMERAL, testDestKey)
                .test()
                .awaitCount(1)
                .assertError(NotFoundException.class);

        // verify metrics
        verifyMetrics(S3MetricsEnum.COPY_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(NotFoundException.class, "404", previousErrorCounts, 1);
    }

    @Test
    @Ignore
    public void testCopyPresignedURLObject() {

        String sourcePresignedUrl = "https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com/dynamic/default/s3qa-test/123xyz?AWSAccessKeyId=ASIA4PSPCSVGAUCL2RIN&Signature=jQorRnovtUP%2BnWuqzgLIE4ZBjpo%3D&x-amz-security-token=FwoGZXIvYXdzEE8aDF%2FLWqXhU6CyNakrOSKGAa6NodFoq1BKFWOfmUsIJ3n9mB0JeUXb08lx4E4u335Z%2FqhVU%2F0Nu%2FFKxjt9Q91sZ7LoYBm5wQFCnXepGTypVHjZVu0BrhDz7hjltntH2E%2BKCv6QHR3gsbTJhPyLxYZFxNQnr7XrtxD6OY8y56YzPrdhPUslezqFqm9soUwFegMvS7m1nWp3KN60hoAGMig54GNj4kPssqH%2FQlxZCY%2FJLbr%2F8WsJKBpo%2FfncBusR7CIfztUoBjHj&Expires=1610739535";
        S3TypeEnum destinationS3Type = S3TypeEnum.DYNAMIC;
        String destinationKeyRelative = "test-json-object";

        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenCallRealMethod();
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, destinationS3Type, destinationKeyRelative)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(putObjectResponse
                        -> Objects.nonNull(putObjectResponse.eTag()))
                .assertValue(putObjectResponse
                        -> Objects.nonNull(putObjectResponse.serverSideEncryption()))
                .assertValue(putObjectResponse
                        -> putObjectResponse.serverSideEncryption() == ServerSideEncryption.AES256);

        // try to get the metadata and verify the ownerId value
        s3ClientRxUnderTest.getMetadata(destinationS3Type, destinationKeyRelative)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(metadata -> metadata.containsKey("ownerId"))
                .assertValue(metadata -> metadata.get("ownerId").equals(ownerId));

        // try to get the metadata of the copied object
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(destinationS3Type, destinationKeyRelative)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty
    }

    @Test
    public void testCopyPresignedURLObject_IncorrectProcessNetworkId() {
        String sourcePresignedUrl = "https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com/dynamic/default/s3qa-test/123xyz?AWSAccessKeyId=ASIA4PSPCSVGAUCL2RIN&Signature=jQorRnovtUP%2BnWuqzgLIE4ZBjpo%3D&x-amz-security-token=FwoGZXIvYXdzEE8aDF%2FLWqXhU6CyNakrOSKGAa6NodFoq1BKFWOfmUsIJ3n9mB0JeUXb08lx4E4u335Z%2FqhVU%2F0Nu%2FFKxjt9Q91sZ7LoYBm5wQFCnXepGTypVHjZVu0BrhDz7hjltntH2E%2BKCv6QHR3gsbTJhPyLxYZFxNQnr7XrtxD6OY8y56YzPrdhPUslezqFqm9soUwFegMvS7m1nWp3KN60hoAGMig54GNj4kPssqH%2FQlxZCY%2FJLbr%2F8WsJKBpo%2FfncBusR7CIfztUoBjHj&Expires=1610739535";
        S3TypeEnum destinationS3Type = S3TypeEnum.DYNAMIC;
        String destinationKeyRelative = "test-json-object";
        String processNetworkId = "507b5a09-e3a2-48e6-8fbb-1a8579622a78";

        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenCallRealMethod();
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, destinationS3Type, destinationKeyRelative, processNetworkId)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class);
    }

    @Test
    public void testCopyPresignedURLObject_InvalidProcessNetworkId() {
        String sourcePresignedUrl = "https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com/dynamic/default/s3qa-test/123xyz?AWSAccessKeyId=ASIA4PSPCSVGAUCL2RIN&Signature=jQorRnovtUP%2BnWuqzgLIE4ZBjpo%3D&x-amz-security-token=FwoGZXIvYXdzEE8aDF%2FLWqXhU6CyNakrOSKGAa6NodFoq1BKFWOfmUsIJ3n9mB0JeUXb08lx4E4u335Z%2FqhVU%2F0Nu%2FFKxjt9Q91sZ7LoYBm5wQFCnXepGTypVHjZVu0BrhDz7hjltntH2E%2BKCv6QHR3gsbTJhPyLxYZFxNQnr7XrtxD6OY8y56YzPrdhPUslezqFqm9soUwFegMvS7m1nWp3KN60hoAGMig54GNj4kPssqH%2FQlxZCY%2FJLbr%2F8WsJKBpo%2FfncBusR7CIfztUoBjHj&Expires=1610739535";
        S3TypeEnum destinationS3Type = S3TypeEnum.DYNAMIC;
        String destinationKeyRelative = "test-json-object";
        String processNetworkId = "abc";

        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenCallRealMethod();
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, destinationS3Type, destinationKeyRelative, processNetworkId)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertErrorMessage("processNetworkId: " + processNetworkId + " is incorrect GUID format");
    }

    @Test
    public void testDoesObjectExist() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.DOES_OBJECT_EXISTS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.DOES_OBJECT_EXISTS);

        String testKey = "test-json-object";

        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);

        // verify metrics
        verifyMetrics(S3MetricsEnum.DOES_OBJECT_EXISTS, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testDoesObjectExist_InvalidKey() {
        String testKey = "testDoesObjectExist_InvalidKey";

        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(false);
    }

    @Test
    public void testDoesObjectExist_EmptyKey() {
        String testKey = "";

        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(false);
    }

    @Test
    public void testDoesObjectExist_NullKey() {
        String testKey = null;

        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(false);
    }

    @Test
    public void testGetModeledObject() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_MODELED_OBJECT);

        String testKey = "test-json-object";

        // try to get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetModeledObject_InvalidKey() {
        String testKey = "testGetModeledObject_InvalidKey";

        // try to get object -> expected to return empty (key not found)
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty
    }

    /**
     * To test that a large modeled object can be retrieved as a stream and reconstructed into the original object.
     */
    @Test
    public void testGetModeledObjectAsStream() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_MODELED_OBJECT_AS_STREAM);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_MODELED_OBJECT_AS_STREAM);

        String testKey = "testGetModeledObjectAsStream";

        // To create a large payload
        String address = "123 New Street".repeat(100000);

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("firstName", "Mickey")
                        .put("lastName", "Mouse")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", address)
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        s3ClientRxUnderTest.getModeledObjectAsStream(S3TypeEnum.DYNAMIC, testKey, S3Options.builder().build())
                .reduce(new StringBuilder(), (sb, buffer) -> {
                    byte[] chunk = new byte[buffer.remaining()];
                    buffer.get(chunk);
                    return sb.append(new String(chunk, StandardCharsets.UTF_8));
                })
                .map(StringBuilder::toString)
                .map(JsonObject::fromJson)
                .map(Try::get)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.getJsonObject("data").equals(jsonObject.getJsonObject("data")));

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_MODELED_OBJECT_AS_STREAM, previousCounterValues, previousTimerValues, 1, 0);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    /**
     * To test that retrieving a modeled object as a stream fails when the requested key does not exist.
     */
    @Test
    public void testGetModeledObjectAsStream_InvalidKey() {
        String testKey = "testGetModeledObjectAsStream_InvalidKey";

        s3ClientRxUnderTest.getModeledObjectAsStream(S3TypeEnum.DYNAMIC, testKey, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(CompletionException.class)
                .assertError(error -> error.getCause() instanceof NoSuchKeyException);
    }

    @Test
    public void testGetUnmodeledObjectAsBytes() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES);

        String testKey = "test-bytes";

        // try to get the object
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_BYTES, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetUnmodeledObjectAsBytes_InvalidKey() {
        String testKey = "testGetUnmodeledObjectAsBytes_InvalidKey";

        // try to get the object -> expected to return empty (key not found)
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty
    }

    /**
     * To test that a large unmodeled object can be retrieved as a stream and reconstructed into the original object.
     */
    @Test
    public void testGetUnmodeledObjectAsStream() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_STREAM);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_STREAM);

        String testKey = "testGetUnmodeledObjectAsStream";

        // To create a large payload
        byte[] testByteArray = "Hello World!".repeat(100000).getBytes();

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, testByteArray, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        s3ClientRxUnderTest.getUnmodeledObjectAsStream(S3TypeEnum.DYNAMIC, testKey)
                .reduce(new ByteArrayOutputStream(), (output, buffer) -> {
                    byte[] chunk = new byte[buffer.remaining()];
                    buffer.get(chunk);
                    output.write(chunk, 0, chunk.length);
                    return output;
                })
                .map(ByteArrayOutputStream::toByteArray)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(bytes -> Arrays.equals(bytes, testByteArray));

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_UNMODELED_OBJECT_AS_STREAM, previousCounterValues, previousTimerValues, 1, 0);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    /**
     * To test that retrieving an unmodeled object as a stream fails when the requested key does not exist.
     */
    @Test
    public void testGetUnmodeledObjectAsStream_InvalidKey() {
        String testKey = "testGetUnmodeledObjectAsStream_InvalidKey";

        s3ClientRxUnderTest.getUnmodeledObjectAsStream(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertError(CompletionException.class)
                .assertError(error -> error.getCause() instanceof NoSuchKeyException);
    }

    /**
     * To test that retrieving an empty unmodeled object as a stream completes without fail and yields empty.
     */
    @Test
    public void testGetUnmodeledObjectAsStream_EmptyObject() {
        String testKey = "testGetUnmodeledObjectAsStream_EmptyObject";

        byte[] testByteArray = "".getBytes();

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, testByteArray, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        s3ClientRxUnderTest.getUnmodeledObjectAsStream(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertComplete(); // expecting empty

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testGetMetadata() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_METADATA);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_METADATA);

        String testKey = "test-json-object";

        // try to get the metadata
        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_METADATA, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetMetadata_InvalidKey() {
        String testKey = "testGetMetadata_InvalidKey";

        // try to get the metadata -> expected to return null (invalid key)
        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty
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

        Single.fromFuture(awsAsyncS3Client.putObjectTagging(request))
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.GET_TAGS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.GET_TAGS);

        // try to get the tags
        s3ClientRxUnderTest.getTags(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(result -> result.size() == 2)
                .assertValue(result -> tags.stream()
                        .allMatch(tag -> result.containsKey(tag.key())))
                .assertValue(result -> tags.stream()
                        .allMatch(tag -> result.get(tag.key()).equals(tag.value())));

        // verify metrics
        verifyMetrics(S3MetricsEnum.GET_TAGS, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testGetTags_InvalidKey() {
        String testKey = "testGetTags_InvalidKey";

        // try to get the tags -> expected to return empty (key not found)
        s3ClientRxUnderTest.getTags(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty
    }

    @Test
    public void testPutAndGetModeledData() throws Exception {

        String testKey = "testPutAndGetModeledData";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // must contain all the metadata attributes
                .assertValue(response -> response.containsKey("schemaId"))
                .assertValue(response -> response.containsKey("schemaVersion"))
                .assertValue(response -> response.containsKey("dataVersion"))
                .assertValue(response -> response.containsKey("description"));

        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.containsKey(LAST_UPDATED_DATE_TIME))
                .assertValue(response -> response.containsKey(LAST_UPDATED_BY_USER_ID));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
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

        // Put the blacklisted file to S3 first
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, blacklistedFileKey, executableBytes)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // Verify the file exists before creating attachment
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, blacklistedFileKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);

        // Mock the getUnmodeledObjectAsBytes call to return the executable bytes
        Mockito.when(s3ClientRxUnderTest.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), eq(blacklistedFileKey)))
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

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(throwable -> Stream.of("blacklisted", "not allowed", "executable")
                        .anyMatch(s -> throwable.getMessage().contains(s)));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, blacklistedFileKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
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

        // Put the blacklisted file to S3 first
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, blacklistedFileKey, executableBytes)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // Verify the file exists before creating attachment
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, blacklistedFileKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);

        // Mock the getUnmodeledObjectAsBytes call to return the executable bytes
        Mockito.when(s3ClientRxUnderTest.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), eq(blacklistedFileKey)))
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

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(err -> err.getMessage().contains("blacklisted extension"));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, blacklistedFileKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testPutModeledObjectWithOctetStreamFileAttachment() throws Exception {
        String testKey = "testPutModeledObjectWithOctetStreamFile";
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

        String fileKey = "GenericBinary";
        byte[] bytes = new byte[]{0x1, 0x2, 0x3, 0x4}; // unspecified binary characters (application/octet-stream)

        // Put the file to S3 STATIC bucket first and ensure it completes

        // Put the file to S3 first
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.STATIC, fileKey, bytes)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // Verify the file exists before creating attachment
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.STATIC, fileKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);

        // Mock the getUnmodeledObjectAsBytes call to return the bytes
        Mockito.when(s3ClientRxUnderTest.getUnmodeledObjectAsBytes(any(S3TypeEnum.class), eq(fileKey)))
                .thenReturn(Maybe.just(bytes));

        JsonObject fileAttachment = new JsonObject()
                .put("fileName", "generic_binary.dat")
                .put("fileExtension", "dat")
                .put("mimeType", "application/octet-stream")
                .put("s3FileReference", fileKey)
                .put("fileStatus", "UPLOADED")
                .put("fileSize", bytes.length);

        // Create documentDetails object with the file attachment to make isDocument = true
        JsonObject documentDetails = new JsonObject()
                .put("documentName", "Generic Document")
                .put("fileExtension", "pdf")
                .put("mimeType", "application/pdf")
                .put("fileSize", bytes.length)
                .put("contentIndexStatus", "IN_PROGRESS")
                .put("document", fileAttachment.toString()); // Add the file as document attachment

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("firstName", "Donald")
                        .put("lastName", "Duck")
                        .put("phone", "1234567890")
                        .put("documentDetails", documentDetails) // This makes isDocument = true
                        .put("genericFile", fileAttachment)
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.STATIC, fileKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testPutModeledObjectWithLargePayload() throws Exception {
        String testKey = "testPutAndGetModeledData";

        // To create a large payload
        String address = "123 New Street".repeat(100000);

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
                                .put("addressLine1", address)
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        PowerMockito.doReturn(true)
                .when((BaseS3Client) s3ClientRxUnderTest, "isDeltaCalculationNeeded", any(), any());

        Mockito.clearInvocations(messageClientRxMock);
        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTest, "isDeltaCalculationNeeded", any(), any());

        ArgumentCaptor<DatameshPipelineManagerDataMeshFactV6> dataMeshFactCaptor = ArgumentCaptor.forClass(DatameshPipelineManagerDataMeshFactV6.class);
        Mockito.verify(messageClientRxMock).publishFact(anyString(), dataMeshFactCaptor.capture());

        // Assert on the fact data section populated in case of large payload
        DatameshPipelineManagerDataMeshFactV6 capturedDataMeshFact = dataMeshFactCaptor.getValue();
        var data = capturedDataMeshFact.getData();
        assertNotNull(data);
        assertEquals("CREATE", data.getActionName());
        assertNotNull("Object Presigned URL can't be null in case of large payload", data.getObjectPresignedUrl());
        assertNull("Updated object should be set as null in case of large payload", data.getUpdatedObject());

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // must contain all the metadata attributes
                .assertValue(response -> response.containsKey("schemaId"))
                .assertValue(response -> response.containsKey("schemaVersion"))
                .assertValue(response -> response.containsKey("dataVersion"))
                .assertValue(response -> response.containsKey("description"));

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(Exception.class)
                .assertError(throwable -> throwable.getMessage().contains("is missing but it is required"));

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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(Exception.class)
                .assertError(throwable -> throwable.getMessage().contains("schemas received are null or empty"));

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
        long previousErrorCounts = getErrorCounts(NotFoundException.class, "404");
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(NotFoundException.class)
                .assertErrorMessage("Schema not found, schemaId:user-schema.json, schemaVersion:10");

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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // must contain all the metadata attributes
                .assertValue(response -> response.containsKey("schemaId"))
                .assertValue(response -> response.containsKey("schemaVersion"))
                .assertValue(response -> response.containsKey("dataVersion"))
                .assertValue(response -> response.containsKey("description"));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(Exception.class)
                .assertError(throwable -> throwable.getMessage().contains("is missing but it is required"));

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
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, bytes, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_UNMODELED_OBJECT_AS_BYTES, previousCounterValues, previousTimerValues, 1, 0);

        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.containsKey(LAST_UPDATED_DATE_TIME))
                .assertValue(response -> response.containsKey(LAST_UPDATED_BY_USER_ID))
                .assertValue(response -> response.containsKey(BaseWorldviewClient.CONTEXTUAL_OWNER_ID))
                .assertValue(response -> response.get(BaseWorldviewClient.CONTEXTUAL_OWNER_ID).equals(contextualOwnerId));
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
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to get the updated object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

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
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV1, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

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
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV2, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        long previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        // try to update the object with schema version 1 (must fail - cannot update to a lower version of the schema)
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV1, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class);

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
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV2WithInvalidSchemaId, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class);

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
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(Exception.class);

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
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(NotFoundException.class);

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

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
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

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
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2)
                .test()
                .awaitCount(1)
                .assertError(Exception.class);

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testUpdateAndGetUnmodeledData() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BYTES);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BYTES);

        String testKey = "test-bytes";
        byte[] bytes = "updated test data".getBytes();

        Map<String, String> metadata = new HashMap<>();
        metadata.put("myCustomAttribute", "myCustomValue");
        S3Options s3Options = S3Options.builder().withMetadataForUnmodeledObject(metadata).build();

        // try to update the object
        s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, bytes, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to get the updated object
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPDATE_UNMODELED_OBJECT_AS_BYTES, previousCounterValues, previousTimerValues, 1, 0);

        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.containsKey(BaseWorldviewClient.CONTEXTUAL_OWNER_ID))
                .assertValue(response -> response.get(BaseWorldviewClient.CONTEXTUAL_OWNER_ID).equals(contextualOwnerId));
    }

    @Test
    public void testDeleteObjectWithoutS3Ownerid() {
        String testKey = "tracelink_twf/test/model/test.txt";

        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertError(AccessDeniedException.class)
                .assertErrorMessage("Operation can't be performed on the restricted folder for : " + testKey);
    }

    @Test
    public void testDeleteObject() throws Exception {
        String testKey = "testDeleteObject";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.DELETE_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.DELETE_OBJECT);

        // put test object
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, testKey.getBytes(), S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to delete the test object
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.DELETE_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        // try to get the deleted object - expected to return empty (key not found)
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty
    }

    @Test
    public void testDeleteObjects() throws Exception {
        List<String> testKeys = new ArrayList<>();

        // put 10 test objects
        for (int i = 0; i < 10; i++) {
            String key = "testDeleteObjects" + i;
            testKeys.add(key);
            s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .test()
                    .awaitCount(1)
                    .assertValueCount(1)
                    .assertNoErrors();
        }

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.DELETE_OBJECTS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.DELETE_OBJECTS);

        // delete the test objects
        s3ClientRxUnderTest.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.size() == 10);

        // verify metrics
        verifyMetrics(S3MetricsEnum.DELETE_OBJECTS, previousCounterValues, previousTimerValues, 1, 0);

        // try to get a deleted object - expecting to fail (key not found)
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0))
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty
    }

    @Test
    public void testListObjects() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.LIST_OBJECTS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.LIST_OBJECTS);

        String testKey = "my-test-key-to-list";

        // put 10 test objects
        for (int i = 0; i < 10; i++) {
            String key = testKey + "/" + i;
            s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .test()
                    .awaitCount(1)
                    .assertValueCount(1)
                    .assertNoErrors();
        }

        //To put 5 test objects on old path (without ownerId)
        for (int i = 0; i < 5; i++) {
            String key = testKey + "/" + i;
            String bucket = "devkubvir-devtest03-dnp-dynamic";
            putUnmodeledObjectOnOldPath(bucket, key);
        }

        // list the test objects from new & old path
        S3Options s3Options = S3Options.builder().withMaxKeysToList(15).build();
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, testKey, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().size() == 15);

        // list all objects when keyRelative is empty
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, null, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().size() == 15);

        // when maxKeysToList is not set in S3Options
        S3Options s3Options4 = S3Options.builder().build();
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, testKey, s3Options4)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().size() == 15);

        long previousErrorCounts = getErrorCounts(BadRequestException.class, "400");

        // when maxKeysToList in S3Options is set an invalid value
        S3Options s3Options5 = S3Options.builder().withMaxKeysToList(-1).build();
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, testKey, s3Options5)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertErrorMessage("Invalid maxKeysToList passed in S3Options. Please provide a value between 1 and 1000");

        // when maxKeysToList in S3Options is set an invalid value
        S3Options s3Options6 = S3Options.builder().withMaxKeysToList(1001).build();
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, testKey, s3Options6)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertErrorMessage("Invalid maxKeysToList passed in S3Options. Please provide a value between 1 and 1000");

        // Fetch all keys from new path and verify the return token should be transition token
        S3Options s3Options7 = S3Options.builder().withMaxKeysToList(10).build();
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, testKey, s3Options7)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().size() == 10)
                .assertValue(response -> response.nextContinuationToken()
                        .equals(S3ClientRxImpl.TRANSITION_TO_OLD_PATH_TOKEN + S3ClientRxImpl.OLD_PATH_ID));

        // list the test objects from new path only
        S3Options s3Options8 = S3Options.builder().withMaxKeysToList(8).build();
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, testKey, s3Options8)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().size() == 8);

        // verify metrics
        verifyMetrics(S3MetricsEnum.LIST_OBJECTS, previousCounterValues, previousTimerValues, 5, 2);
        verifyErrorCounts(BadRequestException.class, "400", previousErrorCounts, 2);
    }

    @Test
    public void testListObjectsInBatches() throws Exception {
        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS);
        var previousTimerValues = getTimerValues(S3MetricsEnum.LIST_NEXT_BATCH_OF_OBJECTS);

        String testKey = "my-test-key-to-list-in-batches";

        // put 12 test objects
        for (int i = 0; i < 10; i++) {
            String key = testKey + "/" + i;
            s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .test()
                    .awaitCount(1)
                    .assertValueCount(1)
                    .assertNoErrors();
        }

        //To put 5 test objects on old path (without ownerId)
        for (int i = 0; i < 5; i++) {
            String key = testKey + "/" + i;
            String bucket = "devkubvir-devtest03-dnp-dynamic";
            putUnmodeledObjectOnOldPath(bucket, key);
        }

        // list the test objects (1st batch)
        S3Options s3Options = S3Options.builder().withMaxKeysToList(5).build();
        final String nextContinuationToken1 = s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, testKey, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().size() == 5)
                .assertValue(response -> Objects.nonNull(response.nextContinuationToken()))
                .values().get(0).nextContinuationToken();

        // list the test objects (2nd batch)
        s3Options = S3Options.builder().withMaxKeysToList(3).build();
        final String nextContinuationToken2 = s3ClientRxUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, testKey, nextContinuationToken1, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().size() == 3)
                .assertValue(response -> Objects.nonNull(response.nextContinuationToken()))
                .values().get(0).nextContinuationToken();

        // list the test objects (3rd batch)
        s3Options = S3Options.builder().withMaxKeysToList(2).build();
        final String nextContinuationToken3 = s3ClientRxUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, testKey, nextContinuationToken2, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().size() == 2)
                .assertValue(response -> Objects.nonNull(response.nextContinuationToken()))
                .assertValue(response -> response.nextContinuationToken()
                        .equals(S3ClientRxImpl.TRANSITION_TO_OLD_PATH_TOKEN + S3ClientRxImpl.OLD_PATH_ID))
                .values().get(0).nextContinuationToken();

        // list the test objects (4th batch)
        s3Options = S3Options.builder().withMaxKeysToList(15).build();
        s3ClientRxUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, testKey, nextContinuationToken3, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().size() == 5)
                .assertValue(response -> Objects.isNull(response.nextContinuationToken()));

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
        PutObjectRequest request = builderRequest.build();

        Single.fromFuture(awsAsyncS3Client.putObject(request, AsyncRequestBody.fromBytes(data.getBytes())))
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();
    }

    @Test
    public void testListObjectsInEmptyBucket() {
        // list the test objects
        S3Options s3Options = S3Options.builder().withMaxKeysToList(10).build();
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-empty-bucket", s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.contents().isEmpty());
    }

    @Test
    public void testMultipartUpload() throws Exception {
        //to do a multipart upload at least 1 part must be >= 5MB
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

        String uploadId = s3ClientRxUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> Objects.nonNull(response.uploadId()))
                .values().get(0).uploadId();

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        s3ClientRxUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId)
                .doOnSuccess(completedParts::add)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        //upload part 2
        ByteBuffer part2ByteBuffer = ByteBuffer.wrap(bytesPart2);
        s3ClientRxUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part2ByteBuffer, 2, uploadId)
                .doOnSuccess(completedParts::add)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        //mark completion
        s3ClientRxUnderTest.completeMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), completedParts, uploadId)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.CREATE_MULTIPART_UPLOAD, previousCounterValues_CreateMultiPart, previousTimerValues_CreateMultiPart, 1, 0);
        verifyMetrics(S3MetricsEnum.UPLOAD_PART, previousCounterValues_UploadPart, previousTimerValues_UploadPart, 2, 0);
        verifyMetrics(S3MetricsEnum.COMPLETE_MULTIPART_UPLOAD, previousCounterValues_CompletePart, previousTimerValues_CompletePart, 1, 0);
    }

    @Test
    public void testAbortMultipartUpload() throws Exception {
        //to do a multipart upload at least 1 part must be >= 5MB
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

        String uploadId = s3ClientRxUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> Objects.nonNull(response.uploadId()))
                .values().get(0).uploadId();

        //upload part 1
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        s3ClientRxUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        //now abort the upload
        s3ClientRxUnderTest.abortMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), uploadId)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.sdkHttpResponse().statusCode() == 204);

        // verify metrics
        verifyMetrics(S3MetricsEnum.CREATE_MULTIPART_UPLOAD, previousCounterValues_CreateMultiPart, previousTimerValues_CreateMultiPart, 1, 0);
        verifyMetrics(S3MetricsEnum.UPLOAD_PART, previousCounterValues_UploadPart, previousTimerValues_UploadPart, 1, 0);
        verifyMetrics(S3MetricsEnum.ABORT_MULTIPART_UPLOAD, previousCounterValues_AbortPart, previousTimerValues_AbortPart, 1, 0);
    }

    // helpers
    public PutObjectResponse putObjectForTesting(byte[] bytes, S3Options s3Options, String keySuffix) {
        return s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testName.getMethodName() + keySuffix, bytes, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(response -> response.sdkHttpResponse().statusCode() == 200)
                .values().get(0);
    }

    public PutObjectResponse putObjectForTesting(byte[] bytes, S3Options s3Options) {
        return putObjectForTesting(bytes, s3Options, "");
    }

    @Test
    public void testPutUpdateAndGetUnmodeledObjectAsBase64Encoded() {
        String testKey = "test-image-2";
        S3Options s3Options = S3Options.builder().withCustomFilenameForDownload("hello_world.txt").build();

        byte[] testByteArray = "Hello World!".getBytes();
        String testBase64Encoded = Base64.getEncoder().encodeToString(testByteArray);
        s3ClientRxUnderTest.putUnmodeledObjectAsBase64Encoded(S3TypeEnum.DYNAMIC, testKey, testBase64Encoded, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        byte[] updatedByteArray = "Hello Universe!".getBytes();
        String updatedBase64Encoded = Base64.getEncoder().encodeToString(updatedByteArray);
        s3ClientRxUnderTest.updateUnmodeledObjectAsBase64Encoded(S3TypeEnum.DYNAMIC, testKey, updatedBase64Encoded, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        s3ClientRxUnderTest.getUnmodeledObjectAsBase64Encoded(S3TypeEnum.DYNAMIC, testKey, s3Options)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();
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
        Method retrieveItems = clazz.getDeclaredMethod("processPipelineRequest", String.class, JsonObject.class, FactGenerator.Action.class, TLCustomizationCache.Customization.class, TLROTSchemaInfoCache.ROTSchemaInfo.class, PipelineRequestContext.class);
        retrieveItems.setAccessible(true);
        Object result = retrieveItems.invoke(mock,testKey, jsonObject, FactGenerator.Action.CREATE, customization, null, pipelineRequestContext);
        Object list = ((SingleObserveOn<?>) result).blockingGet();
        List<PipelineRequestContext> pack = ((PipelineRequestContextPack) list).getPipelineRequestContextList();
        assertNull(pack.get(0).getSubType());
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
        Method retrieveItems = clazz.getDeclaredMethod("processPipelineRequest", String.class, JsonObject.class, FactGenerator.Action.class, TLCustomizationCache.Customization.class, TLROTSchemaInfoCache.ROTSchemaInfo.class, PipelineRequestContext.class);
        retrieveItems.setAccessible(true);
        Object result = retrieveItems.invoke(mock,testKey, jsonObject2, FactGenerator.Action.CREATE, customization, null, pipelineRequestContext);
        Object list = ((SingleObserveOn<?>) result).blockingGet();
        List<PipelineRequestContext> pack = ((PipelineRequestContextPack) list).getPipelineRequestContextList();
        assertEquals("validSubType", pack.get(0).getSubType());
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
        Method retrieveItems = clazz.getDeclaredMethod("processPipelineRequest", String.class, JsonObject.class, FactGenerator.Action.class, TLCustomizationCache.Customization.class, TLROTSchemaInfoCache.ROTSchemaInfo.class, PipelineRequestContext.class);
        retrieveItems.setAccessible(true);
        Object result = retrieveItems.invoke(mock,testKey, jsonObject, FactGenerator.Action.CREATE, customization, null, pipelineRequestContext);
        Object list = ((SingleObserveOn<?>) result).blockingGet();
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
        Method retrieveItems = clazz.getDeclaredMethod("processPipelineRequest", String.class, JsonObject.class, FactGenerator.Action.class, TLCustomizationCache.Customization.class, TLROTSchemaInfoCache.ROTSchemaInfo.class, PipelineRequestContext.class);
        retrieveItems.setAccessible(true);
        Object result = retrieveItems.invoke(mock,testKey, jsonObject, FactGenerator.Action.CREATE, customization, null, pipelineRequestContext);
        Object list = ((SingleObserveOn<?>) result).blockingGet();
        List<PipelineRequestContext> pack = ((PipelineRequestContextPack) list).getPipelineRequestContextList();
        assertEquals("  ",pack.get(0).getSubType());
    }

    @Test
    public void testPreparePipelineRequestWithEmptySubTypeInRequest() {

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

        //    PowerMockito.when(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE)).thenCallRealMethod();
    mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE, fullkey, "solutionID")
            .test()
            .awaitCount(1)
            .assertError(BadRequestException.class)
            .assertErrorMessage("Invalid subType=\""
                    + objectFromRequest.getString("subType")
                    + "\" for key="
                    + fullkey
                    + " : must be same as the previous one");
    }

    @Test
    public void testPreparePipelineRequestWithValidSubTypeInRequest() {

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

        //    PowerMockito.when(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE)).thenCallRealMethod();
        Single.just(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE, fullkey, "solutionID"))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testPreparePipelineRequestWithNoSubTypeInRequest() {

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

        //    PowerMockito.when(mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE)).thenCallRealMethod();
        mock.preparePipelineRequestContext(fullkey, objectFromRequest, objectFromStore, FactGenerator.Action.UPDATE, fullkey, "solutionID")
                .test().assertError(BadRequestException.class)
                .assertErrorMessage("Invalid subType=\""
                        + objectFromRequest.getString("subType")
                        + "\" for key="
                        + fullkey
                        + " : must be same as the previous one");
    }

    @Test
    public void testPutAndGetModeledDataWithIdIsNotPresentInJson() throws Exception {

        String testKey = "testPutAndGetModeledData";
        String keyToGetData = S3TypeEnum.DYNAMIC + "#" + testKey;

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // must contain all the metadata attributes
                .assertValue(response -> response.containsKey(ID))
                .assertValue(response -> response.getString(ID).equals(keyToGetData));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testPutAndGetModeledDataWithIdIsEmptySpaceStringInJson() throws Exception {

        String testKey = "testPutAndGetModeledData";

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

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

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(CompletionException.class)
                .assertError(throwable -> throwable.getCause() instanceof SdkClientException)
                .assertError(throwable -> throwable.getMessage().contains("Validation failed"));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testPutAndGetModeledDataWithIdIsEmptyStringInJson() throws Exception {

        String testKey = "testPutAndGetModeledData";
        String keyToGetData = S3TypeEnum.DYNAMIC + "#" + testKey;

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUT_MODELED_OBJECT);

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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                // must contain all the metadata attributes
                .assertValue(response -> response.containsKey(ID))
                .assertValue(response -> response.getString(ID).equals(keyToGetData));

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 1, 0);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testGetModeledDataWithEmptyId() {
        String defaultId = "";
        s3ClientRxUnderTest.getModeledObject(defaultId)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(e -> e.getLocalizedMessage()
                        .contains("The default Id cannot be empty or null"));
    }

    @Test
    public void testGetModeledDataWithIncorrectFormat() {
        String defaultId = "abc";
        s3ClientRxUnderTest.getModeledObject(defaultId)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(e -> e.getLocalizedMessage()
                        .contains("The default Id should be in the correct format: <bucket-type>#<keyRelative>"));
    }

    @Test
    public void testGetModeledDataWithInvalidBucketName() {
        String defaultId = "abc#def";
        s3ClientRxUnderTest.getModeledObject(defaultId)
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(e -> e.getLocalizedMessage()
                        .contains("is invalid. It can be any of"));
    }

    @Test
    public void testDeleteObjectWithEmptyIdInJsonObject() throws Exception {

        String testKey = "testDeleteObject";
        String id = "DYNAMIC#"+testKey;

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.DELETE_OBJECT_V2);
        var previousTimerValues = getTimerValues(S3MetricsEnum.DELETE_OBJECT_V2);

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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // try to delete the test object
        s3ClientRxUnderTest.deleteModeledObject(id)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // verify metrics
        verifyMetrics(S3MetricsEnum.DELETE_OBJECT_V2, previousCounterValues, previousTimerValues, 1, 0);

        // try to get the deleted object - expected to return empty (key not found)
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty
    }

    @Test
    public void testUpsertModeledObject() throws Exception {
        String testKey = "upsertModeledData";
        var previousCounterValues = getCounterValues(S3MetricsEnum.UPSERT_MODELED_OBJECT);
        var previousTimerValues = getTimerValues(S3MetricsEnum.UPSERT_MODELED_OBJECT);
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
        // attempt to get non-existent object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(0)
                .assertNoErrors()
                .assertComplete(); // expecting empty
        // put the object
        s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();
        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(getObjectOutput -> getObjectOutput.getString("schemaId").equals("user-schema.json"));

        // put + get object with new information
        jsonObject.put("description", "hello world1");
        s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(getObjectOutput -> getObjectOutput.getString("description").equals("hello world1"));

        // verify metrics
        verifyMetrics(S3MetricsEnum.UPSERT_MODELED_OBJECT, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testUpdateOptimisticLockingForMemcache() throws Exception {
        String testKey = "TestKeyForUpdate";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 122)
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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world data 1")
                .put("data", new JsonObject()
                        .put("firstName", "Donald data 1")
                        .put("lastName", "Duck data 1")
                        .put("phone", "1234567890 data 1")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street data 1")
                                .put("addressLine2", "Suite 100 data 1")
                                .put("city", "Boston data 1")
                                .put("state", "Massachusetts data 1")
                                .put("country", "USA data 1")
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
        Supplier<PutObjectResponse> task1 = () -> s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                S3Options.builder()
                        .withEnableOptimisticLocking(true).build()).blockingGet();

        Supplier<PutObjectResponse> task2 = () -> s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject2,
                S3Options.builder()
                        .withEnableOptimisticLocking(true).build()).blockingGet();


        CompletableFuture<PutObjectResponse> future1 = CompletableFuture.supplyAsync(task1, executor);
        CompletableFuture<PutObjectResponse> future2 = CompletableFuture.supplyAsync(task2, executor);

        CompletableFuture.allOf(future1, future2).join();

        executor.shutdown();
        assertTrue(executor.awaitTermination(1, TimeUnit.MINUTES));

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.STATIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testUpdateOptimisticLockingForDataVersion() {
        String testKey = "TestKeyForUpdate";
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
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();
        
        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world data 1")
                .put("data", new JsonObject()
                        .put("firstName", "Donald data 1")
                        .put("lastName", "Duck data 1")
                        .put("phone", "1234567890 data 1")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street data 1")
                                .put("addressLine2", "Suite 100 data 1")
                                .put("city", "Boston data 1")
                                .put("state", "Massachusetts data 1")
                                .put("country", "USA data 1")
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

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                S3Options.builder()
                        .withEnableOptimisticLocking(true).build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();


        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject2,
                S3Options.builder()
                        .withEnableOptimisticLocking(true).build())
                .test()
                .awaitCount(1)
                .assertError(OptimisticLockingException.class);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.STATIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testUpsertOptimisticLockingForMemcache() throws Exception {
        String testKey = "upsertModeledData";
        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                // dataVersion is set to 1 on upsert create
                .put("description", "hello world data 1")
                .put("data", new JsonObject()
                        .put("firstName", "Donald data 1")
                        .put("lastName", "Duck data 1")
                        .put("phone", "1234567890 data 1")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street data 1")
                                .put("addressLine2", "Suite 100 data 1")
                                .put("city", "Boston data 1")
                                .put("state", "Massachusetts data 1")
                                .put("country", "USA data 1")
                                .put("zip", 12345)
                        )
                );
        
        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 2)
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
        Supplier<PutObjectResponse> task1 = () -> s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                S3Options.builder()
                        .withEnableOptimisticLocking(true).build()).blockingGet();

        Supplier<PutObjectResponse> task2 = () -> s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.STATIC, testKey, jsonObject2,
                S3Options.builder()
                        .withEnableOptimisticLocking(true).build()).blockingGet();

        CompletableFuture<PutObjectResponse> future1 = CompletableFuture.supplyAsync(task1, executor);
        CompletableFuture<PutObjectResponse> future2 = CompletableFuture.supplyAsync(task2, executor);

        CompletableFuture.allOf(future1, future2).join();

        executor.shutdown();
        assertTrue(executor.awaitTermination(1, TimeUnit.MINUTES));
    }

    @Test
    public void testUpsertOptimisticLockingForDataVersion() {
        String testKey = "upsertModeledData";
        JsonObject jsonObject1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                // dataVersion is set to 1 on upsert create
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Donald data 1")
                        .put("lastName", "Duck data 1")
                        .put("phone", "1234567890 data 1")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street data 1")
                                .put("addressLine2", "Suite 100 data 1")
                                .put("city", "Boston data 1")
                                .put("state", "Massachusetts data 1")
                                .put("country", "USA data 1")
                                .put("zip", 12345)
                        )
                );

        JsonObject jsonObject2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 0) // dataVersion + 1 <= storedDataVersion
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

        s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.STATIC, testKey, jsonObject1,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        s3ClientRxUnderTest.upsertModeledObject(S3TypeEnum.STATIC, testKey, jsonObject2,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build())
                .test()
                .awaitCount(1)
                .assertError(OptimisticLockingException.class);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.STATIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
    }

    @Test
    public void testUpdateOptimisticLockingDataCacheEnabled() {
        String testKey = "TestKeyForUpdate";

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

        enableCache();

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject,
                        S3Options.builder()
                                .withEnableOptimisticLocking(true).build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.STATIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);

        disableCache();
    }

    @Test
    public void testUpdateOptimisticLockingWithStringDataVersionInPayload() {
        String testKey = "TestKeyForUpdate";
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

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.STATIC, testKey, jsonObject,
                        S3Options.builder()
                                .withEnableOptimisticLocking(true).build())
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors();

        jsonObject.put("dataVersion", "incorrect data version");

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject,
                    S3Options.builder()
                            .withEnableOptimisticLocking(true).build())
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class);

        // Clean up - delete the test file
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.STATIC, testKey)
                .test()
                .awaitCount(1)
                .assertValueCount(1)
                .assertNoErrors()
                .assertValue(true);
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

        NoOpCacheInvalidator cacheInvalidator = Mockito.spy(NoOpCacheInvalidator.newInstance(contextLogger));
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(cacheInvalidator);
        Mockito.when(cacheInvalidator.invalidateKey(any(), anyString())).thenReturn(Single.just(CacheInvalidator.Result.EMPTY.setSuccess(true)));

        CacheInvalidator.Result result1 = CacheInvalidator.Result.newInstance("key");
        result1.setSuccess(false).setThrowable(CacheExceptionUtils.toCacheException(new LockAcquisitionException("Lock acquisition exception")));
        Mockito.when(cacheInvalidator.lockKey(any(), anyString(), anyInt())).thenReturn(Single.just(result1));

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
        Mockito.when(cacheInvalidator.lockKey(any(), anyString(), anyInt())).thenReturn(Single.just(result2));

        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.STATIC, testKey, jsonObject,
                        S3Options.builder()
                                .withEnableOptimisticLocking(true).build())
                .test()
                // Some other Exception from lockCacheKey -> expect a miscellaneous DnpException
                .assertError(DnpException.class)
                // OptimisticLockingException extends DnpException; expect *not* an OptimisticLockingException
                .assertError(throwable -> !(throwable instanceof OptimisticLockingException));

        disableCache();
    }

    @Test
    public void testCopyPresignedUrlRateLimit() {
        String sourcePresignedUrl = "s3_url";
        String ownerId = "owner_id";
        String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<Error><Code>SlowDown</Code></Error>";
        HttpResponse<InputStream> response = new MockHttpResponseImpl<>(503, new ByteArrayInputStream(body.getBytes()));
        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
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
        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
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
        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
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
        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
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
        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, S3TypeEnum.STATIC, ownerId)
                .test()
                .awaitCount(1)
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
        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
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
        Mockito.when(s3ClientRxUnderTest.readPresignedUrl(anyString(), any())).thenReturn(Single.just(response));
        s3ClientRxUnderTest.copyPresignedURLObject(sourcePresignedUrl, S3TypeEnum.STATIC, ownerId)
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage("Got back status 400 when attempted to read the pre-signed url object.");
    }

}
