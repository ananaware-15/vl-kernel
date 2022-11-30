package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.NoOpCacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.pipeline.businessRule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonAttributes;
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
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.spy;

/**
 * Tests for the S3ClientRxImpl class
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTest_BusinessRules extends S3ClientTestBase {
    static S3ClientRxImpl s3ClientRxUnderTest;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";
    static String solutionId = "solutionId";

    private static MeterRegistry registry;
    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static MessageClientRx messageClientRxMock, messageClientRxFailingMock;
    private static SolutionClient solutionClientMock;
    private static EventClientRx eventClientRxMock;
    private static TLAuthzTokenClient tokenClientMock;
    private static EventHeaders eventHeadersMock;

    private static int totalFactMessagesPublished = 0;
    private static SchemaValidator schemaValidator = new SchemaValidator(SchemaType.S3);
    private static List<String> schemas = new ArrayList<>();

    @BeforeClass
    public static void init() throws Exception {
        initMocks();

        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry = new WorldviewMetricRegistry(S3ClientImpl.class, ModuleContext.builder().build());

        // load schemas
        schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"));

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);

        PowerMockito.when(cacheAdapterMock.getCacheInvalidator())
                .thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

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
                contextLogger, moduleContext,
                cacheAdapterMock,
                dnpContextRxMock);

        s3ClientRxUnderTest = spy(s3ClientRx);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

    }

    @Test
    public void testPutObject() throws Exception {
        String testKey = "testPutAndGetObject";
        mockCustomizationResponse();
        JsonObject jsonObject = getTestObject();

        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .test().awaitCount(1).assertNoErrors();

        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey).blockingGet();
    }

    @Test
    public void testPutObject_Failing() throws Exception {
        String testKey = "testPutAndGetObject";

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
            String rules = ResourceUtils.loadResource("s3/rules/test-rules-2.json");
            customization.setBusinessRuleValidatorManager(new BusinessRuleValidatorManager(rules, contextLogger));
            return Single.just(customization);
        }).when((BaseS3Client) s3ClientRxUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString());

        JsonObject jsonObject = getTestObject();

        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.fail();
                })
                .test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof ValidationException
                        && "username is required.".equals(throwable.getMessage()));
    }

    @Test
    public void testPutObject_BusinessRuleInitializationFailed() throws Exception {
        String testKey = "testPutAndGetObject";

        PowerMockito.doAnswer(invocation -> Single.error(new RuntimeException("BusinessRuleValidatorManager: init business rule validator failed"))
        ).when((BaseS3Client) s3ClientRxUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString());

        JsonObject jsonObject = getTestObject();

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof RuntimeException
                        && "BusinessRuleValidatorManager: init business rule validator failed".equals(throwable.getMessage()));
    }

    @Test
    public void testDeleteObject_BusinessRuleInitializationFailed() throws Exception {
        String testKey = "testDeleteObject";
        mockCustomizationResponse();
        JsonObject jsonObject = getTestObject();
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build()).blockingGet();

        PowerMockito.doAnswer(invocation -> Single.error(new RuntimeException("BusinessRuleValidatorManager: init business rule validator failed"))
        ).when((BaseS3Client) s3ClientRxUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString());

        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof RuntimeException
                        && "BusinessRuleValidatorManager: init business rule validator failed".equals(throwable.getMessage()));
    }

    @Test
    public void testDeleteObjectV2_BusinessRuleInitializationFailed() throws Exception {
        String testKey = "testDeleteObjectV2";

        mockCustomizationResponse();
        JsonObject jsonObject = getTestObject();
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build()).blockingGet();

        PowerMockito.doAnswer(invocation -> Single.error(new RuntimeException("BusinessRuleValidatorManager: init business rule validator failed"))
        ).when((BaseS3Client) s3ClientRxUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString());

        s3ClientRxUnderTest.deleteObjectV2(S3TypeEnum.DYNAMIC, testKey)
                .test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof RuntimeException
                        && "BusinessRuleValidatorManager: init business rule validator failed".equals(throwable.getMessage()));
    }


    private JsonObject getTestObject() {
        return new JsonObject()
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
    }
    
    private void mockCustomizationResponse() throws Exception{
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

    private static void initMocks() {

        registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);

        dnpContextRxMock = Mockito.mock(DnpContextRx.class);
        dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Headers headersMock = Mockito.mock(Headers.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextRxMock.log()).thenReturn(contextLogger);

        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);

        tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);

        messageClientRxMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    totalFactMessagesPublished++;
                    return Completable.complete();
                });

        messageClientRxFailingMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxFailingMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    return Completable.error(new BadRequestException("Failed to publish fact message"));
                });

        eventClientRxMock = Mockito.mock(EventClientRx.class);
        solutionClientMock = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClientMock.id())
                .thenReturn(solutionId);
    }
}