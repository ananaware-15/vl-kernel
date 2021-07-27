package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBaseAC;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonAttributes;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * Tests for the S3ClientImpl class with Access Controls enabled
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTestAC_Disabled extends S3ClientTestBaseAC {

    private final String appName = "s3ClientApp-Tester";
    private final String dataspace = "default";
    static String solutionId = "solutionId";
    private final String testKey = "testPutAndGetModeledObject_hasNoAccess_disabledAC";

    /**
     * Create the s3Client to be tested
     */
    public S3ClientRx createS3ClientsUnderTest(boolean isAccessControlsDisabled) throws Exception {
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        // init s3 metric registry
        worldviewMetricRegistry = new WorldviewMetricRegistry(S3ClientRxImplTestAC_Disabled.class, ModuleContext.builder().build());

        // load schemas
        List<String> schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"),
                ResourceUtils.loadResource("s3/schemas/dog-schema.json"));

        schemaValidator = new SchemaValidator(SchemaType.S3);

        // mock event headers
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);

        boolean isLinkingOn = true;

        TLAuthzTokenClient tokenClientMock = null;
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn,
                new HashSet<>(), contextLogger, isAccessControlsDisabled);

        DnpPolicyClientRxImpl dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);

        EventClientRx eventClientRxMock = Mockito.mock(EventClientRx.class);
        SolutionClient solutionClientMock = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClientMock.id())
                .thenReturn(solutionId);

        MessageClientRx messageClientRxMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    return Completable.complete();
                });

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
                cacheAdapterMock);

        S3ClientRxImpl clientUnderTest = Mockito.spy(s3ClientRx);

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
            customization.setBusinessRuleValidatorManager(null);
            return Single.just(customization);
        }).when((BaseS3Client) clientUnderTest, "getLatestCustomizationFromRedis", anyString(), anyString());

        Map<String, String> metadata = new HashMap<>();
        metadata.put("schemaId", "dog-schema.json");
        metadata.put("schemaVersion", "1");
        metadata.put("objectType", "dog-schema");
        metadata.put("ownerId", ownerId);
        PowerMockito.doReturn(Single.just(metadata))
                .when((BaseS3Client) clientUnderTest, "getObjectMetadata", any(S3TypeEnum.class),
                        Mockito.anyString(), Mockito.nullable(String.class));

        return clientUnderTest;
    }

    @Test
    public void testPutAndGetModeledObject_enabledAC_hasNoAccess() throws Exception {
        String key = "testPutAndGetModeledObject_enabledAC_hasNoAccess";
        S3ClientRx clientUnderTest = createS3ClientsUnderTest(false);

        // mock metadata with wrong owner id
        Map<String, String> metadata = new HashMap<>();
        metadata.put("schemaId", "dog-schema.json");
        metadata.put("schemaVersion", "1");
        metadata.put("objectType", "dog-schema");
        metadata.put("ownerId", "wrong-owner-id");
        PowerMockito.doReturn(Single.just(metadata))
                .when((BaseS3Client) clientUnderTest, "getObjectMetadata", any(S3TypeEnum.class),
                        Mockito.anyString(), Mockito.nullable(String.class));

        TestResult testResult = testPutAndGetModeledObject_alsoGetMetadata(clientUnderTest, key);
        Assert.assertTrue(testResult.getEmpty());
        Assert.assertNull(testResult.getException());

        S3ClientRx cleanUpClient = createS3ClientsUnderTest(true);
        cleanUpClient.deleteObject(S3TypeEnum.DYNAMIC, key)
                .test()
                .awaitCount(1)
                .assertValueCount(1);
    }

    @Test
    public void testPutAndGetModeledObject_disabledAC_hasAccess() throws Exception {
        String key = "testPutAndGetModeledObject_disabledAC_hasAccess";
        S3ClientRx clientUnderTest = createS3ClientsUnderTest(true);
        TestResult testResult = testPutAndGetModeledObject_alsoGetMetadata(clientUnderTest, key);
        Assert.assertNotNull(testResult.getResult());
        Assert.assertNull(testResult.getException());

        // make sure that the ownerId in the metadata exists even if AC is disabled
        Assert.assertTrue(((Map<String, String>) testResult.getResult()).containsKey("ownerId"));
        Assert.assertEquals(ownerId, ((Map<String, String>) testResult.getResult()).get("ownerId"));

        clientUnderTest.deleteObject(S3TypeEnum.DYNAMIC, key)
                .test()
                .awaitCount(1)
                .assertValueCount(1);

    }

    public TestResult testPutAndGetModeledObject_alsoGetMetadata(S3ClientRx clientUnderTest, String key) {

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "dog-schema.json")
                .put("schemaVersion", 1)
                .put("objectType", "dog-schema")
                .put("data", new JsonObject()
                        .put("partnerNetworkNodeId", ownerId)
                        .put("name", "Snoopy")
                        .put("breed", "Shih-tzu"));

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, key, jsonObject, S3Options.builder().build())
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

        // try to get the object -> should return result
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        clientUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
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
                .test().awaitCount(1).assertValueCount(1);

        // try to get the object metadata -> should contain "ownerId" irrespective of AC is enabled or disabled
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        final Boolean[] empty3 = {false};
        clientUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out3[0] = response;
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty3[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1).assertValueCount(1);

        return new TestResult(out3[0], err3[0], empty3[0]);
    }
}