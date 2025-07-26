package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.pipeline.rule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.hamcrest.Matchers;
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

@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTest_S3Owner extends S3ClientTestBase {


    static S3ClientRxImpl s3ClientRxUnderTest, s3ClientRxUnderTestFailing1, s3ClientRxUnderTestFailing2;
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
    private static ClientSchemaManager clientSchemaManager;
    private static WvAccessControls wvAccessControls;
    private static List<String> schemas;

    @BeforeClass
    public static void init() throws Exception {
        initMocks();

        // load schemas
        schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"));

        clientSchemaManager = new ClientSchemaManager(SchemaType.S3);

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes, contextLogger);

        s3ClientRxUnderTest = createMockClient(false, false);
        s3ClientRxUnderTestFailing1 = createMockClient(true, false);
        s3ClientRxUnderTestFailing2 = createMockClient(true, true);
    }

    public static S3ClientRxImpl createMockClient(boolean shouldFactGenerationFail, boolean skipFailingTxInCaseOfErrors) throws Exception {

        S3ClientRxImpl client = new S3ClientRxImpl(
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
                shouldFactGenerationFail ? messageClientRxFailingMock : messageClientRxMock,
                WvFactGenerationConfig.create(false, skipFailingTxInCaseOfErrors),
                wvAccessControls,
                contextLogger, moduleContext,
                cacheAdapterMock,
                dnpContextRxMock,
                S3ClientOwner.TRACELINK_TWF);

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
            List<SchemaRegistryInfo> schemaRegistryInfoList = clientSchemaManager.toRegistryInfoList(schemasMatched).get();
            clientSchemaManager.loadSchema(schemaRegistryInfoList);
            customization.setSchemaRegistryInfo(schemaRegistryInfoList.get(0));
            String rules = ResourceUtils.loadResource("s3/rules/test-rules.json");
            customization.setBusinessRuleValidatorManager(new BusinessRuleValidatorManager(rules, contextLogger));
            return Single.just(customization);
        }).when((BaseS3Client) clientUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString(), any(), any());

        return clientUnderTest;
    }

    @Test
    public void testPutUnmodeledObject() throws WvClientException {
        String testKey = "tracelink_twf/test/model/dummy";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        mockMessageClient();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);

        // put the object
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, testKey.getBytes(), S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        int expectedFactMessagesPublishedInThisTest = 0;    // fact messages are not generated for unmodeled objects
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);
    }

    @Test
    public void testPutAndDeleteObject() throws Exception {
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);

        // disable fact generation for put
        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTestFailing1, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));
        String testKey = "tracelink_twf/test/model/dummy";
        // put 10 test objects
        s3ClientRxUnderTestFailing1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, getTestObject(), S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                }).doOnError(throwable -> {
                    Assert.assertNull(throwable);
                })
                    .test().awaitCount(1);

        // enable fact generation for delete -> fails to publish fact message
        PowerMockito.doReturn(true)
                .when((BaseS3Client) s3ClientRxUnderTestFailing1, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // delete the test objects
        s3ClientRxUnderTestFailing1.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertEquals(true, response);
                })
                .doOnError(throwable -> {
                    Assert.assertNull(throwable);
                })
                .test().awaitCount(1);

        // try to get a deleted object - expecting to get the object
        s3ClientRxUnderTestFailing1.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(result -> {
                    Assert.assertNotNull(result);
                })
                .doOnError(throwable -> {
                    Assert.assertNull(throwable);
                })
                .isEmpty()
                .map(isEmpty -> {
                    Assert.assertFalse(isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 0;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 0, 10);
    }

    @Test
    public void testDeleteObjectWithMismatchS3Ownerid1() {
        String testKey = "TRACELINK_AWS/test/model/test.txt";
        try {
            s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey).blockingGet();
            Assert.fail("Did not recieve access denied exception");
        } catch (RuntimeException e) {
            Assert.assertThat(e.getLocalizedMessage(),
                    Matchers.containsString("S3 client owner doesn't match with keyRelative prefix"));
        }
    }

    @Test
    public void testCopyObjectWithIncorrectDesinationKey() {
        String testKey = "TRACELINK_AWS/test/model/test.txt";
        try {
            s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC , "sourceKeyRelative",
                    S3TypeEnum.DYNAMIC, testKey, null).blockingGet();
            Assert.fail("Did not recieve access denied exception");
        } catch (RuntimeException e) {
            Assert.assertThat(e.getLocalizedMessage(),
                    Matchers.containsString("S3 client owner doesn't match with keyRelative prefix"));
        }
    }

    @Test
    public void testGeneratePresignedUrl() throws BadRequestException {
        String testKey = "TRACELINK_TWF/test/model/test.txt";
        try {
            var s3PresignedToPutRequest = S3PresignedToPutRequest
                    .builder()
                    .withKeyRelative(testKey)
                    .withS3Type(S3TypeEnum.DYNAMIC)
                    .withSignatureValidityInMins(10)
                    .build();

            s3ClientRxUnderTest
                    .generatePresignedUrl(s3PresignedToPutRequest).blockingGet();
            Assert.fail("Did not recieve access denied exception");
        } catch (RuntimeException e) {
            Assert.assertThat(e.getLocalizedMessage(),
                    Matchers.containsString("S3 client owner doesn't match with keyRelative prefix"));
        }
    }

    @Test
    public void testPutPresignedUrl() {
        String url = "https://hostname/ownerid%3D00000000-0000-0000-0000-000000000000/tracelink_twf2/temp";
        try {

            s3ClientRxUnderTest.putPresignedObjectBytes(url, null).blockingGet();
            Assert.fail("Did not recieve access denied exception");
        } catch (RuntimeException e) {
            Assert.assertThat(e.getLocalizedMessage(),
                    Matchers.containsString("Operation can't be performed on the restricted folder for"));
        }
    }

    @Test
    public void testDeleteObjectWithMismatchS3Ownerid2() {
        String testKey = "TRACELINK_TWF/test/model/test.txt";
        try {
            s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey).blockingGet();
            Assert.fail("Did not recieve access denied exception");
        } catch (RuntimeException e) {
            Assert.assertThat(e.getLocalizedMessage(),
                    Matchers.containsString("S3 client owner doesn't match with keyRelative prefix"));
        }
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

        tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null, null);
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

}
