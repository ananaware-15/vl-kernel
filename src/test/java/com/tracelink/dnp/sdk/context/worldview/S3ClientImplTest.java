package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.s3.ListS3ObjectsResponse;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.micrometer.core.instrument.MeterRegistry;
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
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.junit.Assert.assertNotNull;

/**
 * Tests for the S3ClientImpl class
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientImplTest extends S3ClientTestBase {
    static S3ClientImpl s3ClientUnderTest;
    static String appName = "s3ClientApp-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";

    private static MeterRegistry registry;
    private static DnpContext dnpContextMock;
    private static DnpPolicyClientImpl dnpPolicyClientImplMock;

    private static S3Options s3Options;

    private final String TEST_APP_NAME = "testApp";

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientUnderTest() throws Exception {
        registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);

        // init s3 metric registry
        S3MetricRegistry s3MetricRegistry =
                new S3MetricRegistry(S3ClientImpl.class, appName);

        // load schemas
        List<String> schemas = new ArrayList<>();
        String userSchemaStr = ResourceUtils.loadResource("s3/schemas/user-schema.json");
        String userSchemaV2Str = ResourceUtils.loadResource("s3/schemas/user-schema-v2.json");
        schemas.add(userSchemaStr);
        schemas.add(userSchemaV2Str);

        SchemaValidator schemaValidator = new SchemaValidator();
        Try.run(() -> {
            // init schema validator
            schemaValidator.loadSchema(schemaValidator.toRegistryInfoList(schemas).get());
        }).onFailure(throwable -> {
            System.out.println("Failed to initialize SchemaValidator");
        });

        dnpContextMock = Mockito.mock(DnpContext.class);
        dnpPolicyClientImplMock = Mockito.mock(DnpPolicyClientImpl.class);
        Headers headersMock = Mockito.mock(Headers.class);
        Mockito.when(dnpContextMock.headers()).thenReturn(headersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextMock.log()).thenReturn(contextLogger);

        Mockito.when(dnpPolicyClientImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Try.ofNullable(Boolean.TRUE));
        Mockito.when(dnpPolicyClientImplMock.verify("policy that returns false")).thenReturn(Try.ofNullable(Boolean.FALSE));
        Mockito.when(dnpContextMock.policy()).thenReturn(dnpPolicyClientImplMock);

        TLAuthzTokenClient tokenClientMock = Mockito.mock(TLAuthzTokenClient.class);
        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn,
                                                                    linkingOffObjectTypes);

        S3ClientImpl s3Client = new S3ClientImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                s3MetricRegistry,
                schemaValidator,
                dnpPolicyClientImplMock,
                wvAccessControls,
                contextLogger);

        s3ClientUnderTest = PowerMockito.spy(s3Client);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");

        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());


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

        try {
            Try<PutObjectResponse> response =
                    s3ClientUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey1, jsonObject, S3Options.builder().build());
            assertNotNull(response.get().eTag());
        } catch (Exception e) {
            Assert.fail();
        }

        // add a test unmodeled object
        String testKey2 = "test-bytes";
        byte[] testByteArray = new String("Hello World!").getBytes();

        try {
            Try<PutObjectResponse> response =
                    s3ClientUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2, testByteArray, S3Options.builder().build());
            assertNotNull(response.get().eTag());
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testDoesObjectExist() {
        System.out.println("-- testDoesObjectExist --");
        String testKey = "test-json-object";
        try {
            boolean doesExist = s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey);
            Assert.assertTrue(doesExist);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testDoesObjectExist_False() {
        System.out.println("-- testDoesObjectExist_False --");
        String testKey = "testDoesObjectExist_False";
        try {
            boolean doesExist = s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey);
            Assert.assertFalse(doesExist);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testDoesObjectExist_EmptyKey() {
        System.out.println("-- testDoesObjectExist_EmptyKey --");
        String testKey = "";
        try {
            boolean doesExist = s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey);
            Assert.assertFalse(doesExist);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testDoesObjectExist_NullKey() {
        System.out.println("-- testDoesObjectExist_NullKey --");
        String testKey = null;
        try {
            boolean doesExist = s3ClientUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey);
            Assert.assertFalse(doesExist);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testGetModeledObject() {
        System.out.println("-- testGetModeledObject --");
        String testKey = "test-json-object";

        try {
            JsonObject result = s3ClientUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNotNull(result);
            Assert.assertNotNull(result.getMap());
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testGetModeledObject_InvalidKey() {
        System.out.println("-- testGetModeledObject_InvalidKey --");
        String testKey = "testGetModeledObject_InvalidKey";

        try {
            JsonObject result = s3ClientUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.fail();
        } catch (Exception e) {
            System.out.println("Expected to fail!, error " + e.getMessage());
        }
    }

    @Test
    public void testGetUnmodeledObjectAsBytes() {
        System.out.println("-- testGetUnmodeledObjectAsBytes --");
        String testKey = "test-bytes";

        try {
            byte[] result = s3ClientUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNotNull(result);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testGetUnmodeledObjectAsBytes_InvalidKey() {
        System.out.println("-- testGetUnmodeledObjectAsBytes_InvalidKey --");
        String testKey = "testGetUnmodeledObjectAsBytes_InvalidKey";

        try {
            byte[] result = s3ClientUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.fail();
        } catch (Exception e) {
            System.out.println("Expected to fail!, error " + e.getMessage());
        }
    }

    @Test
    public void testGetMetadata() throws Exception {
        System.out.println("-- testGetUnmodeledObjectAsBytes_InvalidKey --");
        String testKey = "test-json-object";

        try {
            Map<String, String> result = s3ClientUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNotNull(result);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testGetMetadata_InvalidKey() throws Exception {
        System.out.println("-- testGetMetadata_InvalidKey --");
        String testKey = "testGetMetadata_InvalidKey";

        PowerMockito.doReturn(Single.error(NoSuchKeyException.builder().build()))
                .when(s3ClientUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        try {
            Map<String, String> result = s3ClientUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNull(result);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testPutAndGetModeledData() {
        System.out.println("-- testPutAndGetModeledData --");
        String testKey = "testPutAndGetModeledData";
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
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );

        try {
            Try<PutObjectResponse> response =
                    s3ClientUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build());
            assertNotNull(response.get().eTag());
        } catch (Exception e) {
            Assert.fail();
        }

        try {
            JsonObject result = s3ClientUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNotNull(result);
            Assert.assertNotNull(result.getMap());
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testPutModeledData_InvalidJsonData() {
        System.out.println("-- testPutModeledData_InvalidJsonData --");
        String testKey = "testPutModeledData_InvalidJsonData";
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

        try {
            PutObjectResponse response =
                    s3ClientUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build()).get();
            Assert.fail();
        } catch (Exception e) {
            System.out.println("Expected to fail!, error = " + e.getMessage());
        }
    }

    @Test
    public void testPutModeledData_InvalidSchemaId() {
        System.out.println("-- testPutModeledData_InvalidSchemaId --");
        String testKey = "testPutModeledData_InvalidSchemaId";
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

        try {
            PutObjectResponse response =
                    s3ClientUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build()).get();
            Assert.fail();
        } catch (Exception e) {
            System.out.println("Expected to fail!, error = " + e.getMessage());
        }
    }

    @Test
    public void testPutModeledData_InvalidSchemaVersion() {
        System.out.println("-- testPutModeledData_InvalidSchemaVersion --");
        String testKey = "testPutModeledData_InvalidSchemaVersion";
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

        try {
            PutObjectResponse response =
                    s3ClientUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build()).get();
            Assert.fail();
        } catch (Exception e) {
            System.out.println("Expected to fail!, error = " + e.getMessage());
        }
    }

    @Test
    public void testPutAndGetUnmodeledData() {
        System.out.println("-- testPutUnmodeledData --");
        String testKey = "testPutAndGetUnmodeledData";
        byte[] bytes = "test data".getBytes();

        Map<String, String> metadata = new HashMap<>();
        metadata.put("myCustomAttribute", "myCustomValue");
        S3Options s3Options = S3Options.builder().withMetadataForUnmodeledObject(metadata).build();

        try {
            PutObjectResponse response =
                    s3ClientUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, bytes, S3Options.builder().build()).get();
            Assert.assertNotNull(response);
        } catch (Exception e) {
            Assert.fail();
        }

        try {
            byte[] result = s3ClientUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNotNull(result);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testUpdateAndGetModeledData() {
        System.out.println("-- testUpdateAndGetModeledData --");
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

        try {
            PutObjectResponse response =
                    s3ClientUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build()).get();
            Assert.assertNotNull(response);
        } catch (Exception e) {
            Assert.fail();
        }

        try {
            JsonObject result = s3ClientUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNotNull(result);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testUpdateAndGetUnmodeledData() {
        System.out.println("-- testUpdateAndGetUnmodeledData --");
        String testKey = "test-bytes";
        byte[] bytes = new String("updated test data").getBytes();

        Map<String, String> metadata = new HashMap<>();
        metadata.put("myCustomAttribute", "myCustomValue");
        S3Options s3Options = S3Options.builder().withMetadataForUnmodeledObject(metadata).build();

        try {
            PutObjectResponse response =
                    s3ClientUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, bytes, S3Options.builder().build()).get();
            Assert.assertNotNull(response);
        } catch (Exception e) {
            Assert.fail();
        }

        try {
            byte[] result = s3ClientUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNotNull(result);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testUpdateModeledData_MultiVersionSchema() throws Exception {
        System.out.println("-- testUpdateModeledData_MultiVersionSchema --");
        String testKey = "test-json-object";

        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "2");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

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
        try {
            PutObjectResponse response =
                    s3ClientUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV2, S3Options.builder().build()).get();
            Assert.assertNotNull(response);
        } catch (Exception e) {
            Assert.fail();
        }

        metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "2");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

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

        // try to update the object with schema version 1 (must fail - cannot update to a lower version of the schema)
        try {
            PutObjectResponse response =
                    s3ClientUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV1, S3Options.builder().build()).get();
            Assert.fail();
        } catch (Exception e) {
            Assert.assertNotNull(e);
        }
    }

    @Test
    public void testDeleteObject() {
        System.out.println("-- testDeleteObject --");
        String testKey = "testDeleteObject";

        // put object
        try {
            s3ClientUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, testKey.getBytes(), S3Options.builder().build()).get();
        } catch (Exception e) {
            Assert.fail();
        }

        // delete object
        try {
            boolean isDeleted = s3ClientUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertTrue(isDeleted);
        } catch (Exception e) {
            Assert.fail();
        }

        // try to get the deleted object
        try {
            byte[] result = s3ClientUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.fail();
        } catch (Exception e) {
            System.out.println("Expected to fail!, e = " + e.getMessage());
        }
    }

    @Test
    public void testDeleteObjects() {
        System.out.println("-- testDeleteObjects --");
        List<String> testKeys = new ArrayList<>();

        // put objects
        try {
            for (int i = 0; i < 10; i++) {
                String key = "my-test-key-" + i;
                testKeys.add(key);
                s3ClientUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build()).get();
            }
        } catch (Exception e) {
            Assert.fail();
        }

        // delete object
        try {
            List<String> deletedKeys = s3ClientUnderTest.deleteObjects(S3TypeEnum.DYNAMIC, testKeys).get();
            Assert.assertEquals(deletedKeys.size(), testKeys.size());
        } catch (Exception e) {
            Assert.fail();
        }

        // try to get the deleted object
        try {
            byte[] result = s3ClientUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0)).get();
            Assert.fail();
        } catch (Exception e) {
            System.out.println("Expected to fail!, e = " + e.getMessage());
        }
    }

    @Test
    public void testListObjects() {
        System.out.println("-- testListObjects --");
        List<String> testKeys = new ArrayList<>();

        S3Options s3Options = S3Options.builder().withMaxKeysToList(10).build();

        // put objects
        try {
            for (int i = 0; i < 10; i++) {
                String key = "my-test-key-to-list/" + i;
                testKeys.add(key);
                s3ClientUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build()).get();
            }
        } catch (Exception e) {
            Assert.fail();
        }

        // list objects
        try {
            ListS3ObjectsResponse response =
                    s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list", s3Options).get();
            Assert.assertNotNull(response);
            Assert.assertEquals(response.getS3Objects().size(), 10);
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testListObjectsInBatches() {
        System.out.println("-- testListObjects --");
        List<String> testKeys = new ArrayList<>();

        S3Options s3Options = S3Options.builder().withMaxKeysToList(5).build();

        // put objects
        try {
            for (int i = 0; i < 12; i++) {
                String key = "my-test-key-to-list-in-batches/" + i;
                testKeys.add(key);
                s3ClientUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build()).get();
            }
        } catch (Exception e) {
            Assert.fail();
        }

        // list objects - batch 1
        String continuationToken = null;
        try {
            ListS3ObjectsResponse response =
                    s3ClientUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", s3Options).get();
            Assert.assertNotNull(response);
            Assert.assertEquals(response.getS3Objects().size(), 5);
            Assert.assertNotNull(response.getContinuationToken());
            continuationToken = response.getContinuationToken();
        } catch (Exception e) {
            Assert.fail();
        }

        // list objects - batch 2
        try {
            ListS3ObjectsResponse response =
                    s3ClientUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", continuationToken, s3Options).get();
            Assert.assertNotNull(response);
            Assert.assertEquals(response.getS3Objects().size(), 5);
            Assert.assertNotNull(response.getContinuationToken());
            continuationToken = response.getContinuationToken();
        } catch (Exception e) {
            Assert.fail();
        }

        // list objects - batch 3
        try {
            ListS3ObjectsResponse response =
                    s3ClientUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", continuationToken, s3Options).get();
            Assert.assertNotNull(response);
            Assert.assertEquals(response.getS3Objects().size(), 2);
            Assert.assertNull(response.getContinuationToken());
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        Try<CreateMultipartUploadResponse> start = s3ClientUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        Assert.assertTrue(start.isSuccess());
        String uploadId = start.get().uploadId();
        Assert.assertNotNull(uploadId);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Try<CompletedPart> part1 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        Assert.assertTrue(part1.isSuccess());
        completedParts.add(part1.get());

        //upload part 2
        ByteBuffer part2ByteBuffer = ByteBuffer.wrap(bytesPart2);
        Try<CompletedPart> part2 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part2ByteBuffer, 2, uploadId);
        Assert.assertTrue(part2.isSuccess());
        completedParts.add(part2.get());

        //mark completion
        Try<CompleteMultipartUploadResponse> lastStep = s3ClientUnderTest.completeMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), completedParts, uploadId);
        CompleteMultipartUploadResponse lastResult = lastStep.get();
        Assert.assertEquals(Integer.valueOf(200), Integer.valueOf(lastResult.sdkHttpResponse().statusCode()));
    }

    @Test
    public void testAbortMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        Try<CreateMultipartUploadResponse> start = s3ClientUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        Assert.assertTrue(start.isSuccess());
        String uploadId = start.get().uploadId();
        Assert.assertNotNull(uploadId);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Try<CompletedPart> part1 = s3ClientUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        Assert.assertTrue(part1.isSuccess());
        completedParts.add(part1.get());

        //now abort the upload
        Try<AbortMultipartUploadResponse> abortMultipartUploadResponse = s3ClientUnderTest.abortMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), uploadId);
        Assert.assertTrue(abortMultipartUploadResponse.isSuccess());
        Assert.assertEquals(204, abortMultipartUploadResponse.get().sdkHttpResponse().statusCode());
    }


    @Test
    public void testGetPresignedUrl() throws Exception {
        String testKey = "testGetPresignedUrl";
        byte[] testBytes = "Hello World".getBytes();

        try {
            PutObjectResponse response = s3ClientUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, testBytes, S3Options.builder().build()).get();
            Assert.assertNotNull(response);

            String presignedUrl = s3ClientUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, testKey, 10).get();
            Assert.assertNotNull(presignedUrl);

            byte[] bytes = s3ClientUnderTest.getPresignedObjectBytes(presignedUrl).get();
            Assert.assertTrue(presignedUrl.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com/dynamic/default/s3ClientApp-Tester/testGetPresignedUrl?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date="));
            Assert.assertTrue(presignedUrl.contains("X-Amz-Credential="));
            Assert.assertTrue(presignedUrl.contains("X-Amz-Signature="));
        } catch (Exception e) {
            System.out.println("Error, e = " + e.getMessage());
            Assert.fail();
        }
    }

}