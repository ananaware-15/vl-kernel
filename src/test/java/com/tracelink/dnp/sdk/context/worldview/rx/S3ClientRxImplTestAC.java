package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBaseAC;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.pipeline.businessRule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.schema.SchemaRegistryInfo;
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
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.JsonNode;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * Tests for the S3ClientImpl class with Access Controls enabled
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTestAC extends S3ClientTestBaseAC {

    static String appName = "s3ClientApp-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";
    static String solutionId = "solutionId";

    private static S3ClientRxImpl client1, client2;
    private static S3ClientRxImpl clientUnderTest1, clientUnderTest2;

    /**
     * Create the s3Client to be tested
     */

    public static void createS3ClientsUnderTest() throws Exception {
        createS3ClientsUnderTest(true);
    }

    public static void createS3ClientsUnderTest(boolean hasOwnerId) throws Exception {
        MeterRegistry registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        // init s3 metric registry
        worldviewMetricRegistry = new WorldviewMetricRegistry(S3ClientImpl.class, appName);

        // load schemas
        List<String> schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"));

        schemaValidator = new SchemaValidator(SchemaType.S3);

        // mock event headers
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        if (hasOwnerId) {
            Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        } else {
            Mockito.when(eventHeadersMock.ownerId()).thenReturn(null);
        }

        Headers headersMock = Mockito.mock(Headers.class);

        DnpContextRx dnpContextRxMock = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        PolicyClientRx dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextRxMock.log()).thenReturn(contextLogger);

        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        Mockito.when(dnpPolicyClientRxImplMock.verify("policy that returns false")).thenReturn(Single.just(false));
        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);


        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null);
        boolean isLinkingOn = true;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        EventClientRx eventClientRxMock = Mockito.mock(EventClientRx.class);
        SolutionClient solutionClientMock = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClientMock.id())
                .thenReturn(solutionId);

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn,
                linkingOffObjectTypes, contextLogger);

        WvAccessControls deniedWvAccessControls = PowerMockito.spy(wvAccessControls);
        PowerMockito.doReturn(false)
                .when(deniedWvAccessControls, "hasAccess", Mockito.anyString(), Mockito.anyMap(),
                        Mockito.any(), Mockito.anyBoolean(), Mockito.any());

        MessageClientRx messageClientRxMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    return Completable.complete();
                });

        client1 = new S3ClientRxImpl(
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
                moduleContext);
        clientUnderTest1 = PowerMockito.spy(client1);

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
        }).when((BaseS3Client) clientUnderTest1, "getLatestCustomizationFromRedis", anyString(), anyString());


        client2 = new S3ClientRxImpl(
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
                deniedWvAccessControls,
                contextLogger,
                moduleContext);
        clientUnderTest2 = PowerMockito.spy(client2);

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
        }).when((BaseS3Client) clientUnderTest2, "getLatestCustomizationFromRedis", anyString(), anyString());

    }

    @Test
    public void testPutAndCopyObject_hasAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testPutAndCopyObject_hasAccess";
        String testKeyCopy = "testPutAndCopyObject_hasAccess_copy";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest1);
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to copy the object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest1.copyObject(S3TypeEnum.DYNAMIC, testKey, S3TypeEnum.DYNAMIC, testKeyCopy)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);      // expecting the result
        Assert.assertNull(err2[0]);

        // try to get the copied object
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        clientUnderTest1.getModeledObject(S3TypeEnum.DYNAMIC, testKeyCopy)
                .doOnSuccess(response -> {
                    out3[0] = response;
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out3[0]);      // expecting the result
        Assert.assertNull(err3[0]);
    }

    @Test
    public void testPutAndCopyObject_hasNoAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testPutAndCopyObject_hasNoAccess";
        String testKeyCopy = "testPutAndCopyObject_hasNoAccess_copy";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest1);
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to copy the object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        mockMetadataForAModeledObject(clientUnderTest2);
        clientUnderTest2.copyObject(S3TypeEnum.DYNAMIC, testKey, S3TypeEnum.DYNAMIC, testKeyCopy)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);  // expecting to throw access denied exception
        Assert.assertTrue(err2[0] instanceof AccessDeniedException);
    }

    @Test
    public void testPutAndGetModeledObject_hasAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testPutAndGetModeledObject_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest1);
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to get the object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        clientUnderTest1.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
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
        Assert.assertFalse(empty2[0]);
    }

    @Test
    public void testPutAndGetModeledObject_hasNoAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testPutAndGetModeledObject_hasNoAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest2);
        clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to get the object -> should return null
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        mockMetadataForAModeledObject(clientUnderTest2);
        clientUnderTest2.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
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
        Assert.assertNull(out2[0]);         // expecting null
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testPutObjectAndGetMetadata_hasAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testPutObjectAndGetMetadata_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest1);
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to get the metadata
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        clientUnderTest1.getMetadata(S3TypeEnum.DYNAMIC, testKey)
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
    }

    @Test
    public void testPutObjectAndGetMetadata_hasNoAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testPutObjectAndGetMetadata_hasNoAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest2);
        clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to get the metadata -> should return null
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        clientUnderTest2.getMetadata(S3TypeEnum.DYNAMIC, testKey)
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
        Assert.assertNull(out2[0]);             // expecting null
        Assert.assertNull(err2[0]);
        Assert.assertTrue(empty2[0]);
    }

    @Test
    public void testUpdateAndGetModeledData_hasAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testUpdateAndGetModeledData_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest1);
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to update the object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest1.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting successful update response
        Assert.assertNull(err2[0]);

        // try to get the updated object
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        final Boolean[] empty3 = {false};
        clientUnderTest1.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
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
                .test().awaitCount(1);
        Assert.assertNotNull(out3[0]);          // expecting the result
        Assert.assertNull(err3[0]);
    }

    @Test
    public void testUpdateAndGetModeledData_hasNoAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testUpdateAndGetModeledData_hasNoAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest2);
        clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to update the object -> should throw access denied exception
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest2.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);          // expecting to fail

    }

    @Test
    public void testPutAndDeleteModeledData_hasAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testPutAndDeleteModeledData_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest1);
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to delete the object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest1.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting delete result
        Assert.assertTrue((Boolean) out2[0]);   // result should be true
        Assert.assertNull(err2[0]);

        // try to get the deleted object -> should fail (not found)
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        final Boolean[] empty3 = {false};
        clientUnderTest1.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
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
                .test().awaitCount(1);
        Assert.assertNull(out3[0]);
        Assert.assertNull(err3[0]);
        Assert.assertTrue(empty3[0]);        // expecting empty
    }

    @Test
    public void testPutAndDeleteModeledData_hasNoAccess() throws Exception {
        createS3ClientsUnderTest();
        String testKey = "testPutAndDeleteModeledData_hasNoAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAModeledObject(clientUnderTest2);
        clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to delete the object -> should throw access denied exception
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest2.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);          // expecting to fail

    }


    @Test
    public void testDeleteObjects_hasAccess() throws Exception {
        createS3ClientsUnderTest();
        List<String> testKeys1 = new ArrayList<>();
        List<String> testKeys2 = new ArrayList<>();

        // put 10 test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAnUnmodeledObject(clientUnderTest1);
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-1-" + i;
            testKeys1.add(key);
            clientUnderTest1.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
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
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest1.deleteObjects(S3TypeEnum.DYNAMIC, testKeys1)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);                              // expecting delete result
        Assert.assertEquals(((List) out2[0]).size(), 10);   // expecting no. of deleted keys to be 10
        Assert.assertNull(err2[0]);

        // try to get a deleted object - should fail (not found)
        final byte[][] out3 = {null};
        final Throwable[] err3 = {null};
        final boolean[] empty3 = {false};
        clientUnderTest1.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys1.get(0))
                .doOnSuccess(result -> {
                    out3[0] = result;
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty3[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out3[0]);
        Assert.assertNull(err3[0]);
        Assert.assertTrue(empty3[0]);

        // put 10 modeled test objects
        final Object[] out4 = {null};
        final Throwable[] err4 = {null};
        mockMetadataForAModeledObject(clientUnderTest1);
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-2-" + i;
            testKeys2.add(key);
            clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, key, getJsonObject(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out4[0] = response;
                    })
                    .doOnError(throwable -> {
                        err4[0] = throwable;
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out4[0]);
            Assert.assertNull(err4[0]);
        }

        // delete the test objects
        final Object[] out5 = {null};
        final Throwable[] err5 = {null};
        clientUnderTest1.deleteObjects(S3TypeEnum.DYNAMIC, testKeys2)
                .doOnSuccess(response -> {
                    out5[0] = response;
                })
                .doOnError(throwable -> {
                    err5[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out5[0]);                              // expecting delete result
        Assert.assertEquals(((List) out5[0]).size(), 10);   // expecting no. of deleted keys to be 10
        Assert.assertNull(err5[0]);

        // try to get a deleted object - should fail (not found)
        final byte[][] out6 = {null};
        final Throwable[] err6 = {null};
        final boolean[] empty6 = {false};
        clientUnderTest1.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys2.get(0))
                .doOnSuccess(result -> {
                    out6[0] = result;
                })
                .doOnError(throwable -> {
                    err6[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty6[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out6[0]);
        Assert.assertNull(err6[0]);
        Assert.assertTrue(empty6[0]);
    }

    @Test
    public void testDeleteObjects_hasNoAccess() throws Exception {
        createS3ClientsUnderTest();
        List<String> testKeys1 = new ArrayList<>();
        List<String> testKeys2 = new ArrayList<>();

        // put 10 unmodeled test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAnUnmodeledObject(clientUnderTest2, "wrong-owner-id");
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-1-" + i;
            testKeys1.add(key);
            clientUnderTest2.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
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

        // delete the test objects -> should throw access denied exception
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest2.deleteObjects(S3TypeEnum.DYNAMIC, testKeys1)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);                              // expecting delete result
        Assert.assertEquals(((List) out2[0]).size(), 0);   // expecting no. of deleted keys to be 0
        Assert.assertNull(err2[0]);

        // put 10 modeled test objects
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        mockMetadataForAModeledObject(clientUnderTest2);
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-2-" + i;
            testKeys2.add(key);
            clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, key, getJsonObject(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out3[0] = response;
                    })
                    .doOnError(throwable -> {
                        err3[0] = throwable;
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out3[0]);
            Assert.assertNull(err3[0]);
        }

        // delete the test objects -> should throw access denied exception
        final Object[] out4 = {null};
        final Throwable[] err4 = {null};
        clientUnderTest2.deleteObjects(S3TypeEnum.DYNAMIC, testKeys2)
                .doOnSuccess(response -> {
                    out4[0] = response;
                })
                .doOnError(throwable -> {
                    err4[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out4[0]);                              // expecting delete result
        Assert.assertEquals(((List) out4[0]).size(), 0);   // expecting no. of deleted keys to be 0
        Assert.assertNull(err4[0]);
    }

    @Test
    public void testListObjects_hasAccess() throws Exception {
        createS3ClientsUnderTest();
        List<String> testKeys1 = new ArrayList<>();
        List<String> testKeys2 = new ArrayList<>();

        // put 10 test unmodeled object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAnUnmodeledObject(clientUnderTest1);
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-to-list/" + i;
            testKeys1.add(key);
            clientUnderTest1.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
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

        // list the test objects
        S3Options s3Options = S3Options.builder().withMaxKeysToList(10).build();
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest1.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list", s3Options)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    response.contents().forEach(s3Object -> {
                    });
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting list objects response
        Assert.assertEquals(((ListObjectsV2Response) out2[0]).contents().size(), 10); // expecting 10 objects
        Assert.assertNull(err2[0]);

        // put 10 test modeled object
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        mockMetadataForAModeledObject(clientUnderTest1);
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-to-list-2/" + i;
            testKeys2.add(key);
            clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, key, getJsonObject(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out3[0] = response;
                    })
                    .doOnError(throwable -> {
                        err3[0] = throwable;
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out3[0]);
            Assert.assertNull(err3[0]);
        }

        // list the test objects
        final Object[] out4 = {null};
        final Throwable[] err4 = {null};
        clientUnderTest1.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-2", s3Options)
                .doOnSuccess(response -> {
                    out4[0] = response;
                })
                .doOnError(throwable -> {
                    err4[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out4[0]);          // expecting list objects response
        Assert.assertEquals(((ListObjectsV2Response) out4[0]).contents().size(), 10); // expecting 10 objects
        Assert.assertNull(err4[0]);
    }

    @Test
    public void testListObjects_hasNoAccess() throws Exception {
        createS3ClientsUnderTest();
        List<String> testKeys1 = new ArrayList<>();
        List<String> testKeys2 = new ArrayList<>();

        // put 10 unmodeled test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        mockMetadataForAnUnmodeledObject(clientUnderTest2, "wrong-owner-id");
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-to-list-which-has-no-access/" + i;
            testKeys1.add(key);
            clientUnderTest2.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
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

        // try list the test objects -> empty list expected
        S3Options s3Options = S3Options.builder().withMaxKeysToList(10).build();
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest2.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-which-has-no-access", s3Options)
                .doOnSuccess(response -> {
                    out2[0] = response;
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting list objects response, but empty
        Assert.assertEquals(0, ((ListObjectsV2Response) out2[0]).contents().size()); // expecting 0 objects
        Assert.assertNull(err2[0]);


        // put 10 modeled test objects
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        mockMetadataForAModeledObject(clientUnderTest2);
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-to-list-which-has-no-access-2/" + i;
            testKeys2.add(key);
            clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, key, getJsonObject(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out3[0] = response;
                    })
                    .doOnError(throwable -> {
                        err3[0] = throwable;
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out3[0]);
            Assert.assertNull(err3[0]);
        }

        // try list the test objects -> empty list expected
        final Object[] out4 = {null};
        final Throwable[] err4 = {null};
        clientUnderTest2.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-which-has-no-access-2", s3Options)
                .doOnSuccess(response -> {
                    out4[0] = response;
                })
                .doOnError(throwable -> {
                    err4[0] = throwable;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out4[0]);          // expecting list objects response, but empty
        Assert.assertEquals(0, ((ListObjectsV2Response) out4[0]).contents().size()); // expecting 0 objects
        Assert.assertNull(err4[0]);

    }

    @Test
    public void testPutAndGetModeledObject_DataWithNoOwnerId_hasAccess() throws Exception {
        createS3ClientsUnderTest(false);
        String testKey = "testPutAndGetModeledObject_DataWithNoOwnerId_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        // try to get the object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        clientUnderTest1.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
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
        Assert.assertNotNull(out2[0]);         // expecting the result
        Assert.assertNull(err2[0]);
    }

    // helper method
    public JsonObject getJsonObject() {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("partnerNetworkNodeId", ownerId)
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

    private void mockMetadataForAModeledObject(S3ClientRxImpl client) throws Exception {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");
        metadata.put("ownerId", ownerId);
        metadata.put("partnerNodeId", ownerId);
        PowerMockito.doReturn(Single.just(metadata))
                .when(client, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());
    }

    private void mockMetadataForAnUnmodeledObject(S3ClientRxImpl client) throws Exception {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        PowerMockito.doReturn(Single.just(metadata))
                .when(client, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());
    }

    private void mockMetadataForAnUnmodeledObject(S3ClientRxImpl client, String ownerId) throws Exception {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        PowerMockito.doReturn(Single.just(metadata))
                .when(client, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());
    }

}