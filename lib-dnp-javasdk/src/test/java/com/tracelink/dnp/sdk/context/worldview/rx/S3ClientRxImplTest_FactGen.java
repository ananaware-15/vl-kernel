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
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv2.DatameshPipelineManagerDataMeshFactV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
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
import org.testcontainers.shaded.org.apache.commons.lang.StringUtils;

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
public class S3ClientRxImplTest_FactGen extends S3ClientTestBase {

    static S3ClientRxImpl s3ClientRxUnderTest, s3ClientRxUnderTestFailing1, s3ClientRxUnderTestFailing2;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";
    static String solutionId = "solutionId";
    static String contextualOwnerId = "contextualOwnerId";

    private static MeterRegistry registry;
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
    private static List<String> schemas;

    @BeforeClass
    public static void init() throws Exception {
        initMocks();

        // load schemas
        schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"));

        schemaValidator = new SchemaValidator(SchemaType.S3);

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

    @Test
    public void testPutObject_WithOnBehalfOfApplication() throws WvClientException {
        String testKey = "testPutObject_WithOnBehalfOfApplication";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        mockMessageClientWithOnBehalfOfApplication();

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

        int expectedFactMessagesPublishedInThisTest = 1;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 1, 0);
    }

    @Test
    public void testPutObject_Failing() throws WvClientException {
        String testKey = "testPutObject_Failing";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        JsonObject jsonObject = getTestObject();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        long previousErrorCounts = getErrorCounts(InternalServerErrorException.class, "500");

        // put the object
        s3ClientRxUnderTestFailing1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.fail();
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);

                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 0;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(InternalServerErrorException.class, "500", previousErrorCounts, 1);
    }

    @Test
    public void testPutObject_Failing_2() throws WvClientException {
        // Fails to publish fact message, but does not fail the transaction
        String testKey = "testPutObject_Failing_2";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        JsonObject jsonObject = getTestObject();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);

        // put the object
        s3ClientRxUnderTestFailing2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 0;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testPutAndUpdateObject() throws WvClientException {
        String testKey = "testPutAndUpdateObject";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        mockMessageClient();

        JsonObject jsonObject1 = getTestObject();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);

        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        JsonObject jsonObject2 = getTestObject2();

        // update the object
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2, S3Options.builder().build())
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

        int expectedFactMessagesPublishedInThisTest = 2;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testPutAndUpdateWithSameObject() throws WvClientException {
        String testKey = "testPutAndUpdateWithSameObject";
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

        // update using the same object
        // this will result in no delta changes but the lastUpdatedDateTime field will be updated
        // a fact message will be generated and published
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // expecting two fact messages generated and published during "put" and "update" object
        int expectedFactMessagesPublishedInThisTest = 2;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testPutAndUpdateObject_Failing() throws Exception {
        String testKey = "testPutAndUpdateObject_Failing";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        JsonObject jsonObject1 = getTestObject();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        long previousErrorCounts = getErrorCounts(InternalServerErrorException.class, "500");

        // disable fact generation for put
        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTestFailing1, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // put the object
        s3ClientRxUnderTestFailing1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        JsonObject jsonObject2 = getTestObject2();

        // enable fact generation for update -> fails to publish fact message
        PowerMockito.doReturn(true)
                .when((BaseS3Client) s3ClientRxUnderTestFailing1, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // update the object
        s3ClientRxUnderTestFailing1.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.fail();
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);

                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 0;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(InternalServerErrorException.class, "500", previousErrorCounts, 1);
    }

    @Test
    public void testPutAndUpdateObject_Failing_2() throws Exception {
        String testKey = "testPutAndUpdateObject_Failing_2";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        JsonObject jsonObject1 = getTestObject();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);


        // disable fact generation for put
        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTestFailing2, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // put the object
        s3ClientRxUnderTestFailing2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        JsonObject jsonObject2 = getTestObject2();

        // enable fact generation for update -> fails to publish fact message, but succeeds with the transaction
        PowerMockito.doReturn(true)
                .when((BaseS3Client) s3ClientRxUnderTestFailing2, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // update the object
        s3ClientRxUnderTestFailing2.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();

                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 0;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testPutAndDeleteObject() throws WvClientException {
        String testKey = "testPutAndDeleteObject";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        mockMessageClient();

        JsonObject jsonObject1 = getTestObject();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);

        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // delete the object
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertTrue(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.fail();
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .isEmpty()
                .map(isEmpty -> {
                    Assert.assertTrue(isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1).assertNoErrors();

        int expectedFactMessagesPublishedInThisTest = 2;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 2, 0);
    }

    @Test
    public void testPutAndDeleteObject_Failing() throws Exception {
        String testKey = "testPutAndDeleteObject_Failing";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        JsonObject jsonObject1 = getTestObject();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        long previousErrorCounts = getErrorCounts(InternalServerErrorException.class, "500");

        // disable fact generation for put
        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTestFailing1, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // put the object
        s3ClientRxUnderTestFailing1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // enable fact generation for delete -> fails to publish fact message
        PowerMockito.doReturn(true)
                .when((BaseS3Client) s3ClientRxUnderTestFailing1, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // update the object
        s3ClientRxUnderTestFailing1.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.fail();
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);
                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 0;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 0, 1);
        verifyErrorCounts(InternalServerErrorException.class, "500", previousErrorCounts, 1);
    }

    @Test
    public void testPutAndDeleteObject_Failing_2() throws Exception {
        String testKey = "testPutAndDeleteObject_Failing_2";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        JsonObject jsonObject1 = getTestObject();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);


        // disable fact generation for put
        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTestFailing2, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // put the object
        s3ClientRxUnderTestFailing2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // enable fact generation for delete -> fails to publish fact message, but succeeds with the transaction
        PowerMockito.doReturn(true)
                .when((BaseS3Client) s3ClientRxUnderTestFailing2, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // update the object
        s3ClientRxUnderTestFailing2.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 0;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 0, 1);
    }

    @Test
    public void testPutAndDeleteObjects() throws WvClientException {
        List<String> testKeys = new ArrayList<>();
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        mockMessageClient();

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);

        // put 10 test objects
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-" + i;
            testKeys.add(key);
            s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, key, getTestObject(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        Assert.assertNotNull(response);
                    })
                    .doOnError(throwable -> {
                        Assert.assertNull(throwable);
                    })
                    .test().awaitCount(1);
        }

        // delete the test objects
        s3ClientRxUnderTest.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertEquals(10, response.size());
                })
                .doOnError(throwable -> {
                    Assert.assertNull(throwable);
                })
                .test().awaitCount(1);

        // try to get a deleted object - expecting to fail (key not found)
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0))
                .doOnSuccess(result -> {
                    Assert.assertNull(result);
                })
                .doOnError(throwable -> {
                    Assert.assertNull(throwable);
                })
                .isEmpty()
                .map(isEmpty -> {
                    Assert.assertTrue(isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 20;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 20, 0);
    }

    @Test
    public void testPutAndDeleteObjects_Failing() throws Exception {
        List<String> testKeys = new ArrayList<>();
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);

        // disable fact generation for put
        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTestFailing1, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // put 10 test objects
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-failing-1-" + i;
            testKeys.add(key);
            s3ClientRxUnderTestFailing1.putModeledObject(S3TypeEnum.DYNAMIC, key, getTestObject(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        Assert.assertNotNull(response);
                    })
                    .doOnError(throwable -> {
                        Assert.assertNull(throwable);
                    })
                    .test().awaitCount(1);
        }

        // enable fact generation for delete -> fails to publish fact message
        PowerMockito.doReturn(true)
                .when((BaseS3Client) s3ClientRxUnderTestFailing1, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // delete the test objects
        s3ClientRxUnderTestFailing1.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertEquals(0, response.size());
                })
                .doOnError(throwable -> {
                    Assert.assertNull(throwable);
                })
                .test().awaitCount(1);

        // try to get a deleted object - expecting to get the object
        s3ClientRxUnderTestFailing1.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0))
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
    public void testPutAndDeleteObjects_Failing_2() throws Exception {
        List<String> testKeys = new ArrayList<>();
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        // get previous metrics
        var previousCounterValues = getCounterValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);
        var previousTimerValues = getTimerValues(S3MetricsEnum.PUBLISH_FACT_MESSAGE);

        // disable fact generation for put
        PowerMockito.doReturn(false)
                .when((BaseS3Client) s3ClientRxUnderTestFailing2, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // put 10 test objects
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-failing-2-" + i;
            testKeys.add(key);
            s3ClientRxUnderTestFailing2.putModeledObject(S3TypeEnum.DYNAMIC, key, getTestObject(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        Assert.assertNotNull(response);
                    })
                    .doOnError(throwable -> {
                        Assert.assertNull(throwable);
                    })
                    .test().awaitCount(1);
        }

        // enable fact generation for delete -> fails to publish fact message, but succeeds with the transaction
        PowerMockito.doReturn(true)
                .when((BaseS3Client) s3ClientRxUnderTestFailing2, "isDeltaCalculationNeeded", any(TLCustomizationCache.Customization.class));

        // delete the test objects
        s3ClientRxUnderTestFailing2.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertEquals(10, response.size());
                })
                .doOnError(throwable -> {
                    Assert.assertNull(throwable);
                })
                .test().awaitCount(1);

        // try to get a deleted object - expecting to fail (key not found)
        s3ClientRxUnderTestFailing2.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0))
                .doOnSuccess(result -> {
                    Assert.assertNotNull(result);
                })
                .doOnError(throwable -> {
                    Assert.assertNotNull(throwable);
                })
                .isEmpty()
                .map(isEmpty -> {
                    Assert.assertTrue(isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 0;
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);

        // verify metrics
        verifyMetrics(S3MetricsEnum.PUBLISH_FACT_MESSAGE, previousCounterValues, previousTimerValues, 0, 10);
    }

    @Test
    public void testPutUnmodeledObject() throws WvClientException {
        String testKey = "testPutUnmodeledObject";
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

    private JsonObject getTestObject2() {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Mickey")
                        .put("lastName", "Mouse")
                        .put("phone", "1234567890")
                        .put("email", "mickey@mouse.com")
                        .put("address", new JsonObject()
                                .put("addressLine1", "456 New Street")
                                .put("addressLine2", "Suite 500")
                                .put("city", "Cambridge")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );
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

    private static void mockMessageClientWithOnBehalfOfApplication() {
        messageClientRxMock = Mockito.mock(MessageClientRx.class);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    DatameshPipelineManagerDataMeshFactV2 factMessage = invocation.getArgument(1);
                    Assert.assertTrue(!StringUtils.isEmpty(factMessage.getData().getOnBehalfOfApplicationName()));
                    Assert.assertEquals(appName, factMessage.getData().getOnBehalfOfApplicationName());
                    totalFactMessagesPublished++;
                    return Completable.complete();
                });
    }

}