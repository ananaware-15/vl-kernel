package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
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
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mock;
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
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * Tests for the S3ClientRxImpl class
 */
//@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTest_Versioning extends S3ClientTestBase {
    static S3ClientRxImpl s3ClientRxUnderTest;
    static S3ClientRxImpl unauthorizedS3ClientRxUnderTest;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";
    static String solutionId = "solutionId";
    static String contextualOwnerId = "contextualOwnerId";
    static String partnerNodeId = "partnerNodeId";
    static String processNetworkId = "processNetworkId";

    private static MeterRegistry registry;
    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static MessageClientRx messageClientRxMock;
    private static EventClientRx eventClientRxMock;
    private static SolutionClient solutionClientMock;
    private static S3ClientRxImpl s3ClientRx;

    public static final String AWS_SERVICE_EXCEPTION = "aws service exception.";

    @Mock
    private S3Options s3OptionsMock = Mockito.mock(S3Options.class);

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientUnderTest() throws Exception {
        registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);
        Mockito.when(eventHeadersMock.contextualOwner()).thenReturn(contextualOwnerId);

        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(S3ClientImpl.class, appName);

        // load schemas
        List<String> schemas = List.of(
                ResourceUtils.loadResource("s3/schemas/user-schema.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-v2.json"),
                ResourceUtils.loadResource("s3/schemas/user-schema-ext.json"));

        SchemaValidator schemaValidator = new SchemaValidator(SchemaType.S3);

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
                moduleContext);

        s3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);
        unauthorizedS3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);

        PowerMockito.doReturn(false)
                .when((BaseS3Client) unauthorizedS3ClientRxUnderTest, "hasAccess", Mockito.anyString(),
                        Mockito.anyMap(), anyBoolean());
        PowerMockito.doReturn(Single.just(false))
                .when((BaseS3Client) unauthorizedS3ClientRxUnderTest, "hasAccess", Mockito.any(),
                        Mockito.anyString(), Mockito.anyBoolean());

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

    @Test
    public void testPutModeledObjectAndListObjectVersions() throws Exception {

        // mock metadata for a modeled object
        mockMetadataForAModeledObject();

        // add a test modeled json object
        String testKey = "testPutModeledObjectAndListObjectVersions";
        JsonObject jsonObject = getTestModeledObject();

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.VERSIONED, testKey, jsonObject, S3Options.builder().build())
                .map(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertNotNull(response.versionId());
                    String versionId = response.versionId();
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.VERSIONED, testKey);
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
                .test().awaitCount(1);
    }

    @Test
    public void testPutUnmodeledObjectAndListObjectVersions() throws Exception {

        // mock metadata for a modeled object
        mockMetadataForAModeledObject();

        // add a test modeled json object
        String testKey = "testPutUnmodeledObjectAndListObjectVersions";
        byte[] bytes = getTestUnmodeledObject();

        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.VERSIONED, testKey, bytes, S3Options.builder().build())
                .map(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertNotNull(response.versionId());
                    String versionId = response.versionId();
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.VERSIONED, testKey);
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
                .test().awaitCount(1);
    }

    @Test
    public void testPutAndUpdateModeledObjectAndListObjectVersions() throws Exception {

        // mock metadata for a modeled object
        mockMetadataForAModeledObject();

        // add a test modeled json object
        String testKey = "testPutAndUpdateModeledObjectAndListObjectVersions";
        JsonObject jsonObject = getTestModeledObject();
        JsonObject jsonObject2 = getTestModeledObject2();

        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.VERSIONED, testKey, jsonObject, S3Options.builder().build())
                .map(putObjectResponse -> {
                    Assert.assertNotNull(putObjectResponse);
                    Assert.assertNotNull(putObjectResponse.versionId());
                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.VERSIONED, testKey, jsonObject2).blockingGet();
                })
                .map(updateObjectResponse -> {
                    Assert.assertNotNull(updateObjectResponse);
                    Assert.assertNotNull(updateObjectResponse.versionId());
                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.VERSIONED, testKey);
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
                .test().awaitCount(1);
    }

//    @Test
//    public void testPutAndUpdateModeledObjectAndListObjectVersionsWithVersionIdMarker() throws Exception {
//
//        // mock metadata for a modeled object
//        mockMetadataForAModeledObject();
//
//        // add a test modeled json object
//        String testKey = "testPutAndUpdateModeledObjectAndListObjectVersionsWithVersionIdMarker";
//        JsonObject jsonObject1 = getTestModeledObject();
//        JsonObject jsonObject2 = getTestModeledObject2();
//
//        List<String> versionIds = new ArrayList<>();
//
//        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.VERSIONED, testKey, jsonObject1, S3Options.builder().build())
//                .map(putObjectResponse -> {
//                    // v1 of the object is created
//                    Assert.assertNotNull(putObjectResponse);
//                    Assert.assertNotNull(putObjectResponse.versionId());
//                    versionIds.add(putObjectResponse.versionId());
//                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.VERSIONED, testKey, jsonObject2).blockingGet();
//                })
//                .map(updateObjectResponse1 -> {
//                    // v2 of the object is created
//                    Assert.assertNotNull(updateObjectResponse1);
//                    Assert.assertNotNull(updateObjectResponse1.versionId());
//                    versionIds.add(updateObjectResponse1.versionId());
//                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.VERSIONED, testKey, jsonObject1).blockingGet();
//                })
//                .map(updateObjectResponse2 -> {
//                    // v3 of the object is created
//                    Assert.assertNotNull(updateObjectResponse2);
//                    Assert.assertNotNull(updateObjectResponse2.versionId());
//                    versionIds.add(updateObjectResponse2.versionId());
//                    return s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.VERSIONED, testKey, jsonObject2).blockingGet();
//                })
//                .map(updateObjectResponse3 -> {
//                    // v4 of the object is created
//                    Assert.assertNotNull(updateObjectResponse3);
//                    Assert.assertNotNull(updateObjectResponse3.versionId());
//                    versionIds.add(updateObjectResponse3.versionId());
//                    // now list versions starting from v2 onwards
//                    S3Options s3Options = S3Options.builder().withVersionIdMarker(versionIds.get(2)).build();
//                    return s3ClientRxUnderTest.listObjectVersions(S3TypeEnum.VERSIONED, testKey, s3Options);
//                })
//                .map(listObjectVersionsResponseMaybe -> {
//                    Assert.assertFalse(listObjectVersionsResponseMaybe.isEmpty().blockingGet());
//                    return listObjectVersionsResponseMaybe.blockingGet();
//                })
//                .map(listObjectVersionsResponse -> {
//                    Assert.assertNotNull(listObjectVersionsResponse);
//                    Assert.assertNotNull(listObjectVersionsResponse.versions());
//                    // expecting only 2 versionIds instead 4 as we've asked the API to list the versions from v2 onwards
//                    Assert.assertEquals(2, listObjectVersionsResponse.versions().size());
//                    return listObjectVersionsResponse;
//                })
//                .doOnError(throwable -> {
//                    Assert.fail("Should not have failed");
//                })
//                .test().awaitCount(1);
//    }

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
                );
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
                );
    }

    public static byte[] getTestUnmodeledObject() {
        return "Hello World!".getBytes();
    }

    public static byte[] getTestUnmodeledObject2() {
        return "HELLO WORLD!".getBytes();
    }

    public static void mockMetadataForAModeledObject() throws Exception {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());
    }

    public static void mockMetadataForAnUnmodeledObject() throws Exception {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());
    }
}