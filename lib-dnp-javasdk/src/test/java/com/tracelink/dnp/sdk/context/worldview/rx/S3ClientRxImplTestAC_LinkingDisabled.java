package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Sets;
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
import com.tracelink.dnp.sdk.context.worldview.NoOpCacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBaseAC;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestUtil;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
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
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * Tests for the S3ClientImpl class with Access Controls enabled
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTestAC_LinkingDisabled extends S3ClientTestBaseAC {

    private final String appName = "s3ClientApp-Tester";
    private final String dataspace = "default";
    static String solutionId = "solutionId";

    public S3ClientRx createS3ClientsUnderTest(boolean isLinkingOn, Set<String> linkingOffObjectTypes, boolean hasAccess) throws Exception {
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        // init s3 metric registry
        worldviewMetricRegistry = new WorldviewMetricRegistry(S3ClientRxImplTestAC_LinkingDisabled.class, ModuleContext.builder().build());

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

        TLAuthzTokenClient tokenClientMock = WorldviewClientTestUtil.mockOwnerMemberships(ownerId, appName, null);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);
        Mockito.when(tokenClientMock.getUserId()).thenReturn(userId);
        EventClientRx eventClientRxMock = Mockito.mock(EventClientRx.class);
        SolutionClient solutionClientMock = Mockito.mock(SolutionClient.class);
        Mockito.when(solutionClientMock.id())
                .thenReturn(solutionId);

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn,
                linkingOffObjectTypes, contextLogger);

        DnpPolicyClientRxImpl dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);

        MessageClientRx messageClientRxMock = Mockito.mock(MessageClientRx.class);
        PowerMockito.when(messageClientRxMock.publishFact(anyString(), any()))
                .thenAnswer(invocation -> {
                    return Completable.complete();
                });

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
                contextLogger,
                moduleContext,
                cacheAdapterMock,
                dnpContextRxMock);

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

        PowerMockito.doAnswer(invocation -> {
            return hasAccess;
        }).when((BaseS3Client) clientUnderTest, "hasAccess", anyString(), anyMap());

        return clientUnderTest;
    }

    @Test
    public void testPutAndGetModeledObject_LinkingOnTrue_hasNoAccess() throws Exception {
        String testKey = "testPutAndGetModeledObject_LinkingOnTrue_hasNoAccess";
        S3ClientRx clientUnderTest = createS3ClientsUnderTest(true, Sets.newHashSet(), false);

        TestResult testResult1 = putModeledObject(clientUnderTest, testKey);

        // mock metadata with wrong owner id
        Map<String, String> metadata = new HashMap<>();
        metadata.put("schemaId", "dog-schema.json");
        metadata.put("schemaVersion", "1");
        metadata.put("objectType", "dog-schema");
        metadata.put("ownerId", "wrong-owner-id");

        PowerMockito.doReturn(Single.just(metadata))
                .when((BaseS3Client)clientUnderTest, "getObjectMetadata", Mockito.anyString(),
                        Mockito.anyString(), Mockito.nullable(String.class));

        TestResult testResult2 = getModeledObject(clientUnderTest, testKey);
        Assert.assertTrue(testResult2.getEmpty());
        Assert.assertNull(testResult2.getException());

        S3ClientRx cleanUpS3Client = createS3ClientsUnderTest(false, Sets.newHashSet(), true);
        cleanUpS3Client.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test().awaitCount(1).assertValue(true);
    }

    @Test
    public void testPutAndGetModeledObject_LinkingOnFalse_hasAccess() throws Exception {
        String testKey = "testPutAndGetModeledObject_LinkingOnFalse_hasAccess";
        S3ClientRx clientUnderTest = createS3ClientsUnderTest(false, Sets.newHashSet(), true);
        TestResult testResult = testPutAndGetModeledObject(clientUnderTest, testKey);
        Assert.assertNotNull(testResult.getResult());
        Assert.assertNull(testResult.getException());

        clientUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test().awaitCount(1).assertValue(true);

    }

    @Test
    public void testPutAndGetModeledObject_LinkingOffObject_hasAccess() throws Exception {
        Set<String> linkingOffObjectTypes = new HashSet<>();
        linkingOffObjectTypes.add("dog-schema.json");
        String testKey = "testPutAndGetModeledObject_LinkingOffObject_hasAccess";
        S3ClientRx clientUnderTest = createS3ClientsUnderTest(true, linkingOffObjectTypes, true);
        TestResult testResult = testPutAndGetModeledObject(clientUnderTest, testKey);
        Assert.assertNotNull(testResult.getResult());
        Assert.assertNull(testResult.getException());

        clientUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test().awaitCount(1).assertValue(true);
    }

    private TestResult testPutAndGetModeledObject(S3ClientRx clientUnderTest, String testKey) {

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
        clientUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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
                .test().awaitCount(1);

        return new TestResult(out2[0], err2[0], empty2[0]);
    }

    private TestResult putModeledObject(S3ClientRx clientUnderTest, String testKey) {

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "dog-schema.json")
                .put("schemaVersion", 1)
                .put("objectType", "dog-schema")
                .put("data", new JsonObject()
                        .put("partnerNodeId", ownerId)
                        .put("name", "Snoopy")
                        .put("breed", "Shih-tzu"));


        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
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

        return new TestResult(out1[0], err1[0], null);
    }

    private TestResult getModeledObject(S3ClientRx clientUnderTest, String testKey) {
        // try to get the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        final Boolean[] empty1 = {false};
        clientUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty1[0] = isEmpty;
                    return isEmpty;
                })
                .test().awaitCount(1);

        return new TestResult(out1[0], err1[0], empty1[0]);
    }

}