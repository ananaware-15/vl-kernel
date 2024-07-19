package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.rule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper;

import java.util.*;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;

public class TLOSClientRxImplTest extends S3ClientTestBase {

    static S3ClientRxImpl s3ClientRxUnderTest;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";
    static String solutionId = "solutionId";
    static String contextualOwnerId = "contextualOwnerId";

    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static MessageClientRx messageClientRxMock, messageClientRxFailingMock;
    private static SolutionClient solutionClientMock;
    private static EventClientRx eventClientRxMock;
    private static TLAuthzTokenClient tokenClientMock;
    private static EventHeaders eventHeadersMock;

    private static int totalFactMessagesPublished = 0;
    private static SchemaValidator schemaValidator;
    private static WvAccessControls wvAccessControls;
    private static ElasticsearchClientRxFactory elasticsearchClientRxFactory = mock(ElasticsearchClientRxFactory.class);
    private static List<String> schemas;

    @BeforeClass
    public static void init() throws Exception {
        initMocks();

        // load schemas
        var schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"),
                ResourceUtils.loadResource("/elasticsearch/schemas/dnpPlayer.schema.json"),
                ResourceUtils.loadResource("/elasticsearch/additional_schemas/dnpPlayer.schemaVersion2.schema.json"),
                ResourceUtils.loadResource("/elasticsearch/schemas/dnpCity.schema.json"),
                ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser.schema.json"),
                ResourceUtils.loadResource("/elasticsearch/schemas/dnpHike.schema.json"),
                ResourceUtils.loadResource("/elasticsearch/schemas/tlqe:dnpUser.schema.json"),
                ResourceUtils.loadResource("/elasticsearch/schemas/dnpNoMapping.schema.json"),
                ResourceUtils.loadResource("/elasticsearch/schemas/dnpUser1.schema.json"));


        schemaValidator = new SchemaValidator(SchemaType.S3);

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);

        s3ClientRxUnderTest = createMockClient(false, false);
        ElasticsearchClientRx elasticsearchClientRx = createElasticsearchClient(defaultAppName, defaultDataspace,
                defaultOwnerId, wvAccessControls, null);
    }

    public static S3ClientRxImpl createMockClient(boolean shouldFactGenerationFail, boolean skipFailingTxInCaseOfErrors) throws Exception {

        S3ClientRxImpl client = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                worldviewMetricRegistryMock,
                schemaValidator,
                dnpPolicyClientRxImplMock,
                solutionClientMock,
                Mockito.mock(RedisClient.class),
                eventClientRxMock,
                shouldFactGenerationFail ? messageClientRxFailingMock : messageClientRxMock,
                WvFactGenerationConfig.create(false, skipFailingTxInCaseOfErrors),
                wvAccessControls,
                contextLogger, moduleContext,
                cacheAdapterMock,
                dnpContextRxMock);

        S3ClientRxImpl clientUnderTest = spy(client);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");
        PowerMockito.doReturn(Single.just(metadata))
                .when(clientUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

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
        }).when((BaseS3Client) clientUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString());

        return clientUnderTest;
    }

    @Test
    public void testPutAndGetObject() throws WvClientException {
        String testKey = "testPutAndGetObject";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        mockMessageClient();

        JsonObject jsonObject = getTestObject();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);

        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .isEmpty()
                .map(isEmpty -> {
                    if (isEmpty) {
                        Assert.fail();
                    }
                    return isEmpty;
                })
                .test().awaitCount(1).assertNoErrors();

        int expectedFactMessagesPublishedInThisTest = 1;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 1, 0);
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

    private static void initMocks() {
        TestUtils.setupMicrometerMetrics();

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

        messageClientRxMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    totalFactMessagesPublished++;
                    return Completable.complete();
                });

        tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);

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

    private static void mockMessageClient() {
        messageClientRxMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    totalFactMessagesPublished++;
                    return Completable.complete();
                });
    }

    private ElasticsearchClientRxImpl createElasticsearchClient(String appName,
                                                                       String dataspace,
                                                                       String ownerId,
                                                                       WvAccessControls wvAccessControls,
                                                                       String processNetworkId) throws Exception {

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.appName()).thenReturn(appName);
        Mockito.when(eventHeaders.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeaders.ownerId()).thenReturn(ownerId);
        if (processNetworkId != null) {
            Mockito.when(eventHeaders.processNetworkId()).thenReturn(processNetworkId);
        } else {
            Mockito.when(eventHeaders.processNetworkId()).thenReturn(null);
        }

        TestUtils.setupMicrometerMetrics();

        when(elasticsearchClientRxFactory.getElasticsearchClient()).thenReturn(restHighLevelClient);
        when(elasticsearchClientRxFactory.getElasticsearchRxClient()).thenReturn(restHighLevelClientRx);

        when(elasticsearchClientRxFactory.getElasticsearchClient(anyBoolean())).thenReturn(restHighLevelClient);
        when(elasticsearchClientRxFactory.getElasticsearchRxClient(anyBoolean())).thenReturn(restHighLevelClientRx);

        ElasticsearchClientRxImpl elasticsearchClientRx = PowerMockito.spy(new ElasticsearchClientRxImpl(contextLogger,
                DnpHeaderDataAdapter.from(eventHeaders),
                schemaValidator,
                wvAccessControls,
                restHighLevelClientRx,
                restHighLevelClient,
                worldviewMetricRegistryMock,
                PowerMockito.mock(RedisClient.class),
                dnpContextRx,
                elasticsearchClientRxFactory));

        mockCustomizationFromRedis(elasticsearchClientRx, schemaValidator);

        return elasticsearchClientRx;
    }


    public void mockCustomizationFromRedis(ElasticsearchClientRxImpl esClient, SchemaValidator schemaValidator) throws Exception {
        PowerMockito.doAnswer(invocation -> {
            TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
            String schemaId = invocation.getArgument(1);
            org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper mapper = new org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper();
            List<String> schemasMatched = new ArrayList<>();
            for (String schemaStr : schemas) {
                org.testcontainers.shaded.com.fasterxml.jackson.databind.JsonNode schema = mapper.readTree(schemaStr);
                if (schema.get(JsonAttributes.OBJECT_TYPE).asText().equals(schemaId.split(".json")[0])) {
                    schemasMatched.add(schemaStr);
                }
            }
            if (schemasMatched.size() > 0) {
                List<SchemaRegistryInfo> schemaRegistryInfoList = schemaValidator.toRegistryInfoList(schemasMatched).get();
                schemaValidator.loadSchema(schemaRegistryInfoList);
                customization.setSchemaRegistryInfo(schemaRegistryInfoList.get(0));
            }
            return Single.just(customization);
        }).when((BaseWorldviewClient) esClient, "getNoOpsLatestCustomizationFromRedis", anyString(), anyString());
    }

}
