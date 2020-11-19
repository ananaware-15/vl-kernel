package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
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
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.junit.Assert.assertNotNull;

/**
 * Tests for the S3ClientRxImpl class
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTest extends S3ClientTestBase {
    static S3ClientRxImpl s3ClientRxUnderTest;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";

    private static MeterRegistry registry;
    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;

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

        dnpContextRxMock = Mockito.mock(DnpContextRx.class);
        dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Headers headersMock = Mockito.mock(Headers.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextRxMock.log()).thenReturn(contextLogger);

        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        Mockito.when(dnpPolicyClientRxImplMock.verify("policy that returns false")).thenReturn(Single.just(false));
        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);

        TLAuthzTokenClient tokenClientMock = Mockito.mock(TLAuthzTokenClient.class);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes);

        // s3ClientRxUnderTest = new S3ClientRxFactory(dnpContextRxMock, moduleContext,Vertx.vertx()).createClient();
        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                s3MetricRegistry,
                schemaValidator,
                dnpPolicyClientRxImplMock,
                wvAccessControls,
                contextLogger);


        s3ClientRxUnderTest = PowerMockito.spy(s3ClientRx);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("objectTypeSchemaVersion", "1");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        // add a test modeled json object
        String testKey1 = "test-json-object";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 1)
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

        final PutObjectResponse[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey1, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey1, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in adding %s, error = %s", testKey1, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // add a test unmodeled object
        String testKey2 = "test-bytes";
        byte[] testByteArray = new String("Hello World!").getBytes();

        final PutObjectResponse[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey2, testByteArray, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey2, response.eTag()));
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in adding %s, error = %s", testKey2, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testGetPresignedUrl_Authorized() {
        // make opa return true (approving the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        Single<String> single = s3ClientRxUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, "test-json-object", 10);
        TestObserver<String> testObserver = single.test();
        testObserver.awaitTerminalEvent();
        testObserver.assertNoErrors().assertComplete();
        final String result = testObserver.values().get(0);
        System.out.println(result);
        Assert.assertTrue(result.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
    }

    @Test
    public void testGetPresignedUrl_Authorized_WithCustomFileName() {
        // make opa return true (approving the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        // add custom filename in S3Options
        S3Options s3Options = S3Options.builder().withCustomFilenameForDownload("hello_world.txt").build();
        Single<String> single = s3ClientRxUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, "test-json-object", 10, s3Options);
        TestObserver<String> testObserver = single.test();
        testObserver.awaitTerminalEvent();
        testObserver.assertNoErrors().assertComplete();
        final String result = testObserver.values().get(0);
        System.out.println(result);
        Assert.assertTrue(result.startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
        Assert.assertTrue(result.contains("response-content-disposition"));
    }

    @Test
    public void testGetPresignedUrl_UnAuthorized() {
        // make opa return false (disapproving the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(false));
        Single<String> single = s3ClientRxUnderTest.getPresignedUrl(S3TypeEnum.DYNAMIC, "test-json-object", 10);
        TestObserver<String> testObserver = single.test();
        testObserver.awaitTerminalEvent();
        testObserver.assertError(ForbiddenException.class)
                .assertErrorMessage("caller is not authorized to run getPresignedUrl");
    }

    @Test
    public void testGeneratePresignedUrlToGetObject_Authorized() {
        System.out.println("-- testGeneratePresignedUrlToGetObject_Authorized --");

        // make opa return true (approving the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));

        String testKey = "test-json-object";

        final String[] out = {null};
        final Throwable[] err = {null};

        // generate presigned url to put object
        S3PresignedToGetRequest request = Try.of(() -> S3PresignedToGetRequest.builder()
                .withS3Type(S3TypeEnum.DYNAMIC)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .build()).get();
        s3ClientRxUnderTest.generatePresignedUrl(request)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result: " + response);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testGeneratePresignedUrlToGetObject_Authorized, srcKey:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);

        Assert.assertNotNull(out[0]);       // expecting the result
        Assert.assertNull(err[0]);
        Assert.assertTrue(out[0].startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
    }

    @Test
    public void testGeneratePresignedUrlToGetObject_Unauthorized() {
        System.out.println("-- testGeneratePresignedUrlToGetObject_Unauthorized --");

        // make opa return false (denying the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(false));

        String testKey = "test-json-object";

        final String[] out = {null};
        final Throwable[] err = {null};

        // generate presigned url to put object
        S3PresignedToGetRequest request = Try.of(() -> S3PresignedToGetRequest.builder()
                .withS3Type(S3TypeEnum.DYNAMIC)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .build()).get();
        s3ClientRxUnderTest.generatePresignedUrl(request)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result: " + response);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Expected Error in testGeneratePresignedUrlToGetObject_Unauthorized, srcKey:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);

        Assert.assertNotNull(err[0]);       // expecting the error
        Assert.assertEquals(err[0].getMessage(), "caller is not authorized to perform this action");
    }

    @Test
    public void testGeneratePresignedUrlToPutObject_Authorized() {
        System.out.println("-- testGeneratePresignedUrlToPutObject_Authorized --");

        // make opa return true (approving the action)
        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));

        String testKey = "testGeneratePresignedUrlToPutObject_Authorized";

        final String[] out = {null};
        final Throwable[] err = {null};

        // generate presigned url to put object
        S3PresignedToPutRequest request = Try.of(() -> S3PresignedToPutRequest.builder()
                .withS3Type(S3TypeEnum.DYNAMIC)
                .withKeyRelative(testKey)
                .withSignatureValidityInMins(10)
                .build()).get();
        s3ClientRxUnderTest.generatePresignedUrl(request)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result: " + response);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testGeneratePresignedUrlToPutObject_Authorized, srcKey:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);

        Assert.assertNotNull(out[0]);       // expecting the result
        Assert.assertNull(err[0]);
        Assert.assertTrue(out[0].startsWith("https://devkubvir-devtest03-dnp-dynamic.s3.amazonaws.com"));
    }

    @Test
    public void testCopyObject_betweenPath() {
        System.out.println("-- testCopyObject_betweenPath --");
        String testSrcKey = "test-json-object";
        String testDestKey = "test-json-object-copy";

        final CopyObjectResponse[] out = {null};
        final Throwable[] err = {null};

        // copy from source to destination
        s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC, testSrcKey, S3TypeEnum.DYNAMIC, testDestKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result: " + response.copyObjectResult().eTag());
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testCopyObject_betweenPath, srcKey:%s, destKey:%s, error:%s", testSrcKey, testDestKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result
        Assert.assertNull(err[0]);

        // check if object exists at destination
        final Boolean[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testDestKey)
                .doOnSuccess(exists -> {
                    out2[0] = exists;
                    System.out.println("Result: " + exists);
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testCopyObject_betweenPath, srcKey:%s, destKey:%s, error:%s", testSrcKey, testDestKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);       // expecting the result to be true
        Assert.assertTrue(out2[0]);
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testCopyObject_betweenS3Types() {
        System.out.println("-- testCopyObject_betweenS3Types --");
        String testSrcKey = "test-json-object";
        String testDestKey = "test-json-object-copy";

        final CopyObjectResponse[] out = {null};
        final Throwable[] err = {null};

        // copy from source to destination
        s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC, testSrcKey, S3TypeEnum.EPHEMERAL, testDestKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result: " + response.copyObjectResult().eTag());
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testCopyObject_betweenS3Types, srcKey:%s, destKey:%s, error:%s", testSrcKey, testDestKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result
        Assert.assertNull(err[0]);

        // check if object exists at destination
        final Boolean[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.EPHEMERAL, testDestKey)
                .doOnSuccess(exists -> {
                    out2[0] = exists;
                    System.out.println("Result: " + exists);
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testCopyObject_betweenS3Types, srcKey:%s, destKey:%s, error:%s", testSrcKey, testDestKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);       // expecting the result to be true
        Assert.assertTrue(out2[0]);
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testCopyObject_srcObjectDoesnotExist() {
        System.out.println("-- testCopyObject_srcObjectDoesnotExist --");
        String testSrcKey = "test-json-object-that-doesnot-exist";
        String testDestKey = "test-json-object-that-doesnot-exist-copy";

        final CopyObjectResponse[] out = {null};
        final Throwable[] err = {null};

        // copy from source to destination
        s3ClientRxUnderTest.copyObject(S3TypeEnum.DYNAMIC, testSrcKey, S3TypeEnum.EPHEMERAL, testDestKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result: " + response.copyObjectResult().eTag());
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Expected - Error in testCopyObject_srcObjectDoesnotExist, srcKey:%s, destKey:%s, error:%s", testSrcKey, testDestKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(err[0]);       // expecting the error
    }

    @Test
    public void testDoesObjectExist() {
        System.out.println("-- testDoesObjectExist --");
        String testKey = "test-json-object";

        final Boolean[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(exists -> {
                    out[0] = exists;
                    System.out.println("Result: " + exists);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testDoesObjectExist, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result to be true
        Assert.assertTrue(out[0]);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testDoesObjectExist_InvalidKey() {
        System.out.println("-- testDoesObjectExist_InvalidKey --");
        String testKey = "testDoesObjectExist_InvalidKey";

        final Boolean[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(exists -> {
                    out[0] = exists;
                    System.out.println("Result: " + exists);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testDoesObjectExist_InvalidKey, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result to be false
        Assert.assertFalse(out[0]);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testDoesObjectExist_EmptyKey() {
        System.out.println("-- testDoesObjectExist_EmptyKey --");
        String testKey = "";

        final Boolean[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(exists -> {
                    out[0] = exists;
                    System.out.println("Result: " + exists);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testDoesObjectExist_EmptyKey, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result to be false
        Assert.assertFalse(out[0]);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testDoesObjectExist_NullKey() {
        System.out.println("-- testDoesObjectExist_NullKey --");
        String testKey = null;

        final Boolean[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.doesObjectExist(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(exists -> {
                    out[0] = exists;
                    System.out.println("Result: " + exists);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testDoesObjectExist_NullKey, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result to be false
        Assert.assertFalse(out[0]);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testGetModeledObject() {
        System.out.println("-- testGetModeledObject --");
        String testKey = "test-json-object";

        // try to get the object
        final JsonObject[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result = " + response.getMap());
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testGetModeledObject, key:%s, error:%s", testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);       // expecting the result
        Assert.assertNull(err[0]);
    }

    @Test
    public void testGetModeledObject_InvalidKey() {
        System.out.println("-- testGetModeledObject_InvalidKey --");
        String testKey = "testGetModeledObject_InvalidKey";

        // try to get object -> expected to fail (key not found)
        final JsonObject[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result = " + response.getMap());
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Expected - Error in testGetModeledObject, key:%s, error:%s", testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNull(err[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testGetUnmodeledObjectAsBytes() {
        System.out.println("-- testGetUnmodeledObjectAsBytes --");
        String testKey = "test-bytes";

        // try to get the object
        final byte[][] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result = " + new String(response, StandardCharsets.UTF_8));
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testGetUnmodeledObjectAsBytes, key:%s, error:%s",
                            testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);           // expecting the result
        Assert.assertNull(err[0]);
    }

    @Test
    public void testGetUnmodeledObjectAsBytes_InvalidKey() {
        System.out.println("-- testGetUnmodeledObjectAsBytes_InvalidKey --");
        String testKey = "testGetUnmodeledObjectAsBytes_InvalidKey";

        // try to get the object -> expected to fail (key not found)
        final byte[][] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Result = " + new String(response, StandardCharsets.UTF_8));
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Expected - Error in testGetUnmodeledObjectAsBytes_InvalidKey, key:%s, error:%s",
                            testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNull(err[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testGetMetadata() {
        System.out.println("-- testGetMetadata --");
        String testKey = "test-json-object";

        // try to get the metadata
        final Object[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(metadata -> {
                    out[0] = metadata;
                    System.out.println("Result = " + metadata);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testGetMetadata, key:%s, error:%s", testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);           // expecting the result
        Assert.assertNull(err[0]);
    }

    @Test
    public void testGetMetadata_InvalidKey() throws Exception {
        System.out.println("-- testGetMetadata_InvalidKey --");
        String testKey = "testGetMetadata_InvalidKey";

        PowerMockito.doReturn(Single.error(NoSuchKeyException.builder().build()))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        // try to get the metadata -> expected to return null (invalid key)
        final Object[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getMetadata(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(metadata -> {
                    out[0] = metadata;
                    System.out.println("Result = " + metadata);
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testGetMetadata, key:%s, error:%s", testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNull(err[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testPutAndGetModeledData() {
        System.out.println("-- testPutAndGetModeledData --");
        String testKey = "testPutAndGetModeledData";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 1)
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
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutAndGetModeledData, key:%s, error:%s", testKey, throwable));
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // get the object
        final JsonObject[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Result = " + response.getMap());
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testPutAndGetModeledData, key:%s, error:%s", testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);

        // must contain all the metadata attributes
        Assert.assertTrue(out2[0].containsKey("schemaId"));
        Assert.assertTrue(out2[0].containsKey("objectTypeSchemaVersion"));
        Assert.assertTrue(out2[0].containsKey("dataVersion"));
        Assert.assertTrue(out2[0].containsKey("description"));
    }

    @Test
    public void testPutModeledData_InvalidJsonData() {
        System.out.println("-- testPutModeledData_InvalidJsonData --");
        String testKey = "testPutModeledData_InvalidJsonData";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 1)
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
        final Object[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out[0] = response;
                    Assert.fail("Must have failed, invalid data");
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Expected - Error in testPutModeledData_InvalidJsonData, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNotNull(err[0]);       // expecting to fail
    }

    @Test
    public void testPutModeledData_InvalidSchemaId() {
        System.out.println("-- testPutModeledData_InvalidSchemaId --");
        String testKey = "testPutModeledData_InvalidSchemaId";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "invalid-user-schema.json")
                .put("objectTypeSchemaVersion", 1)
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
        final Object[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out[0] = response;
                    Assert.fail("Must have failed, invalid data");
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Expected - Error in testPutModeledData_InvalidSchemaId, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNotNull(err[0]);       // expecting to fail
    }

    @Test
    public void testPutModeledData_InvalidSchemaVersion() {
        System.out.println("-- testPutModeledData_InvalidSchemaVersion --");
        String testKey = "testPutModeledData_InvalidSchemaVersion";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 10)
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
        final Object[] out = {null};
        final Throwable[] err = {null};
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out[0] = response;
                    Assert.fail("Must have failed, invalid data");
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Expected - Error in testPutModeledData_InvalidSchemaVersion, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out[0]);
        Assert.assertNotNull(err[0]);       // expecting to fail
    }

    @Test
    public void testPutAndGetUnmodeledData() {
        System.out.println("-- testPutUnmodeledData --");
        String testKey = "testPutAndGetUnmodeledData";
        byte[] bytes = "test data".getBytes();

        Map<String, String> metadata = new HashMap<>();
        metadata.put("myCustomAttribute", "myCustomValue");
        S3Options s3Options = S3Options.builder().withMetadataForUnmodeledObject(metadata).build();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, bytes, s3Options)
                .doOnSuccess(response -> {
                    out1[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutAndGetUnmodeledData, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // get the object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Result = " + new String(response, StandardCharsets.UTF_8));
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in getting testPutAndGetUnmodeledData, key:%s, error:%s",
                            testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testUpdateAndGetModeledData() {
        System.out.println("-- testUpdateAndGetModeledData --");
        String testKey = "test-json-object";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 1)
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
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testUpdateAndGetModeledData, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // try to get the updated object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Result = " + response.getMap());
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in getting testUpdateAndGetModeledData, key:%s, error:%s",
                            testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);      // expecting the result
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testUpdateModeledData_MultiVersionSchema() throws Exception {
        System.out.println("-- testUpdateModeledData_MultiVersionSchema --");
        String testKey = "test-json-object";

        Map<String, String> metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("objectTypeSchemaVersion", "1");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        // same schema version
        JsonObject jsonObjectV1 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 1)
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
        final Object[] out0 = {null};
        final Throwable[] err0 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out0[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err0[0] = throwable;
                    System.out.println(String.format("Error in testUpdateModeledData_MultiVersionSchema, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out0[0]);          // expecting the result
        Assert.assertNull(err0[0]);

        metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("objectTypeSchemaVersion", "1");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        // higher schema version
        JsonObject jsonObjectV2 = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 2)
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
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV2, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testUpdateModeledData_MultiVersionSchema, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);          // expecting the result
        Assert.assertNull(err1[0]);

        // lower schema version
        metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("objectTypeSchemaVersion", "2");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        // try to update the object with schema version 1 (must fail - cannot update to a lower version of the schema)
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testUpdateModeledData_MultiVersionSchema, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);             // expecting to fail

        // invalid schema version
        metadata = new HashMap<>();
        metadata.put("ownerId", ownerId);
        metadata.put("schemaId", "user-schema.json");
        metadata.put("objectTypeSchemaVersion", "2");
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxUnderTest, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        JsonObject jsonObjectV2WithInvalidSchemaId = new JsonObject()
                .put("schemaId", "invalid-user-schema.json")
                .put("objectTypeSchemaVersion", 2)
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
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObjectV2WithInvalidSchemaId, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out3[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                    System.out.println(String.format("Error in testUpdateModeledData_MultiVersionSchema, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out3[0]);
        Assert.assertNotNull(err3[0]);             // expecting to fail
    }

    @Test
    public void testUpdateModeledData_InvalidJsonObject() {
        System.out.println("-- testUpdateModeledData_InvalidJsonObject --");
        String testKey = "test-json-object";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 1)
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
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Expected - Error in testUpdateModeledData_InvalidJsonObject, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out1[0]);
        Assert.assertNotNull(err1[0]);      // expecting to fail
    }

    @Test
    public void testUpdateModeledData_InvalidKey() {
        System.out.println("-- testUpdateModeledData_InvalidJsonObject --");
        String testKey = "invalid-json-object";
        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 1)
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

        // try to update the object -> expected to fail (invalid key)
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Expected - Error in testUpdateModeledData_InvalidJsonObject, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out1[0]);
        Assert.assertNotNull(err1[0]);      // expecting to fail
    }

    @Test
    public void testUpdateAndGetUnmodeledData() {
        System.out.println("-- testUpdateAndGetUnmodeledData --");
        String testKey = "test-bytes";
        byte[] bytes = new String("updated test data").getBytes();

        Map<String, String> metadata = new HashMap<>();
        metadata.put("myCustomAttribute", "myCustomValue");
        S3Options s3Options = S3Options.builder().withMetadataForUnmodeledObject(metadata).build();

        // try to update the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.updateUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, bytes, s3Options)
                .doOnSuccess(response -> {
                    out1[0] = response;
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testUpdateAndGetUnmodeledData, key:%s, error:%s", testKey, throwable));
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // try to get the updated object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Result = " + new String(response, StandardCharsets.UTF_8));
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in getting testUpdateAndGetUnmodeledData, key:%s, error:%s",
                            testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting the result
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testDeleteObject() {
        System.out.println("-- testDeleteObject --");
        String testKey = "testDeleteObject";

        // put test object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, testKey.getBytes(), S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testDeleteObject, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // try delete the test object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Result = " + response);
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testDeleteObject, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);          // expecting the result
        Assert.assertNull(err1[0]);

        // try to get the deleted object - expected to fail (key not found)
        final byte[][] out3 = {null};
        final Throwable[] err3 = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(result -> {
                    out3[0] = result;
                    System.out.println(String.format("Result = %s", result));
                })
                .doOnError(throwable -> {
                    System.out.println(String.format("EXPECTED - Error in testDeleteObject, key:%s, error:%s",
                            testKey, throwable));
                    err3[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);

        Assert.assertNull(out3[0]);
        Assert.assertNull(err3[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testDeleteObjects() {
        System.out.println("-- testDeleteObjects --");
        List<String> testKeys = new ArrayList<>();

        // put 10 test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-" + i;
            testKeys.add(key);
            s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out1[0] = response;
                        System.out.println("Added key - " + key);
                    })
                    .doOnError(throwable -> {
                        err1[0] = throwable;
                        System.out.println(String.format("Error in testDeleteObjects, key:%s, error:%s", key, throwable));
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out1[0]);
            Assert.assertNull(err1[0]);
        }

        // delete the test objects
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Deleted Keys = ");
                    response.forEach(System.out::println);
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testDeleteObjects, key:%s, error:%s", testKeys, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);              // expecting the result
        Assert.assertEquals(((List) out2[0]).size(), 10);   // no of deleted keys should be 10
        Assert.assertNull(err2[0]);

        // try to get a deleted object - expecting to fail (key not found)
        final byte[][] out3 = {null};
        final Throwable[] err3 = {null};
        final Boolean[] empty = {false};
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0))
                .doOnSuccess(result -> {
                    out3[0] = result;
                    System.out.println(String.format("Result = %s", result));
                })
                .doOnError(throwable -> {
                    System.out.println(String.format("EXPECTED - Error in testDeleteObjects, key:%s, error:%s",
                            testKeys.get(0), throwable));
                    err3[0] = throwable;
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);

        Assert.assertNull(out3[0]);
        Assert.assertNull(err3[0]);
        Assert.assertTrue(empty[0]);        // expecting empty
    }

    @Test
    public void testListObjects() {
        System.out.println("-- testListObjects --");
        List<String> testKeys = new ArrayList<>();

        // put 10 test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-to-list/" + i;
            testKeys.add(key);
            s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out1[0] = response;
                        System.out.println("Added key - " + key);
                    })
                    .doOnError(throwable -> {
                        err1[0] = throwable;
                        System.out.println(String.format("Error in testListObjects, key:%s, error:%s", key, throwable));
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out1[0]);
            Assert.assertNull(err1[0]);
        }

        // list the test objects
        S3Options s3Options = S3Options.builder().withMaxKeysToList(10).build();
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list", s3Options)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Listed Keys = ");
                    response.contents().forEach(s3Object -> {
                        System.out.println(s3Object.key());
                    });
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testListObjects, key:%s, error:%s", testKeys, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting list objects result
        Assert.assertEquals(((ListObjectsV2Response) out2[0]).contents().size(), 10);  // no of objects should be 10
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testListObjectsInBatches() {
        System.out.println("-- testListObjects --");
        List<String> testKeys = new ArrayList<>();

        // put 12 test objects
        final Object[] out = {null};
        final Throwable[] err = {null};
        for (int i = 0; i < 12; i++) {
            String key = "my-test-key-to-list-in-batches/" + i;
            testKeys.add(key);
            s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out[0] = response;
                        System.out.println("Added key - " + key);
                    })
                    .doOnError(throwable -> {
                        err[0] = throwable;
                        System.out.println(String.format("Error in testListObjects, key:%s, error:%s", key, throwable));
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out[0]);
            Assert.assertNull(err[0]);
        }

        // list the test objects (1st batch)
        S3Options s3Options = S3Options.builder().withMaxKeysToList(5).build();
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        final String[] nextContinuationToken1 = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", s3Options)
                .doOnSuccess(response -> {
                    out1[0] = response;
                    nextContinuationToken1[0] = response.nextContinuationToken();
                    System.out.println("Listed Keys (1st batch) = ");
                    response.contents().forEach(s3Object -> {
                        System.out.println(s3Object.key());
                    });
                    System.out.println("Continuation Token = " + response.nextContinuationToken());
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testListObjects, key:%s, error:%s", testKeys, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);          // expecting 5 objects
        Assert.assertEquals(((ListObjectsV2Response) out1[0]).contents().size(), 5);
        Assert.assertNotNull(((ListObjectsV2Response) out1[0]).nextContinuationToken());
        Assert.assertNull(err1[0]);

        // list the test objects (2nd batch)
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final String[] nextContinuationToken2 = {null};
        s3ClientRxUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", nextContinuationToken1[0], s3Options)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    nextContinuationToken2[0] = response.nextContinuationToken();
                    System.out.println("Listed Keys (2nd batch) = ");
                    response.contents().forEach(s3Object -> {
                        System.out.println(s3Object.key());
                    });
                    System.out.println("Continuation Token = " + response.nextContinuationToken());
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testListObjects, key:%s, error:%s", testKeys, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting 5 more objects
        Assert.assertEquals(((ListObjectsV2Response) out2[0]).contents().size(), 5);
        Assert.assertNotNull(((ListObjectsV2Response) out2[0]).nextContinuationToken());
        Assert.assertNull(err2[0]);

        // list the test objects (2nd batch)
        final Object[] out3 = {null};
        final Throwable[] err3 = {null};
        final String[] nextContinuationToken3 = {null};
        s3ClientRxUnderTest.listNextBatchOfObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-batches", nextContinuationToken2[0], s3Options)
                .doOnSuccess(response -> {
                    out3[0] = response;
                    nextContinuationToken3[0] = response.nextContinuationToken();
                    System.out.println("Listed Keys (2nd batch) = ");
                    response.contents().forEach(s3Object -> {
                        System.out.println(s3Object.key());
                    });
                    System.out.println("Continuation Token = " + response.nextContinuationToken());
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                    System.out.println(String.format("Error in testListObjects, key:%s, error:%s", testKeys, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out3[0]);          // expecting last 2 objects
        Assert.assertEquals(((ListObjectsV2Response) out3[0]).contents().size(), 2);
        Assert.assertNull(((ListObjectsV2Response) out3[0]).nextContinuationToken());
        Assert.assertNull(err3[0]);
    }

    @Test
    public void testListObjectsInEmptyBucket() {
        System.out.println("-- testListObjectsInEmptyBucket --");

        // list the test objects
        S3Options s3Options = S3Options.builder().withMaxKeysToList(10).build();
        final Object[] out = {null};
        final Throwable[] err = {null};
        final Boolean[] empty = {null};
        s3ClientRxUnderTest.listObjects(S3TypeEnum.DYNAMIC, "my-test-key-to-list-in-empty-bucket", s3Options)
                .doOnSuccess(response -> {
                    out[0] = response;
                    System.out.println("Listed Keys = ");
                    response.contents().forEach(s3Object -> {
                        System.out.println(s3Object.key());
                    });
                })
                .doOnError(throwable -> {
                    err[0] = throwable;
                    System.out.println(String.format("Error in testListObjectsInEmptyBucket, error:%s", throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out[0]);           // expecting no objects
        Assert.assertEquals(((ListObjectsV2Response) out[0]).contents().size(), 0);
        Assert.assertNull(err[0]);
    }

    @Test
    public void testMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        CreateMultipartUploadResponse[] out = {null};
        Throwable[] err = {null};
        Single<CreateMultipartUploadResponse> start = s3ClientRxUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        start.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        String uploadId = out[0].uploadId();
        assertNotNull(uploadId);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        CompletedPart[] completedPart = {null};
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Single<CompletedPart> part1 = s3ClientRxUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        part1.doOnSuccess(m -> completedPart[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        completedParts.add(completedPart[0]);

        //upload part 2
        ByteBuffer part2ByteBuffer = ByteBuffer.wrap(bytesPart2);
        Single<CompletedPart> part2 = s3ClientRxUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part2ByteBuffer, 2, uploadId);
        part2.doOnSuccess(m -> completedPart[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        completedParts.add(completedPart[0]);

        //mark completion
        CompleteMultipartUploadResponse[] completeMultipartUploadResponse = {null};
        Single<CompleteMultipartUploadResponse> lastStep = s3ClientRxUnderTest.completeMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), completedParts, uploadId);
        lastStep.doOnSuccess(m -> completeMultipartUploadResponse[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);

    }

    @Test
    public void testAbortMultipartUpload() throws Exception {
        //to do a multi-part upload at least 1 part must be >= 5MB
        byte[] bytesPart1 = new byte[1024 * 1024 * 5];
        new Random().nextBytes(bytesPart1);
        byte[] bytesPart2 = new byte[4000];
        new Random().nextBytes(bytesPart2);

        CreateMultipartUploadResponse[] out = {null};
        Throwable[] err = {null};
        Single<CreateMultipartUploadResponse> start = s3ClientRxUnderTest.createMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName());
        start.doOnSuccess(m -> out[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        String uploadId = out[0].uploadId();
        assertNotNull(uploadId);

        List<CompletedPart> completedParts = new ArrayList<>();

        //upload part 1
        CompletedPart[] completedPart = {null};
        ByteBuffer part1ByteBuffer = ByteBuffer.wrap(bytesPart1);
        Single<CompletedPart> part1 = s3ClientRxUnderTest.uploadPart(S3TypeEnum.DYNAMIC, testName.getMethodName(), part1ByteBuffer, 1, uploadId);
        part1.doOnSuccess(m -> completedPart[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        completedParts.add(completedPart[0]);

        //now abort the upload
        AbortMultipartUploadResponse[] abortMultipartUploadResponse = {null};
        Single<AbortMultipartUploadResponse> single = s3ClientRxUnderTest.abortMultipartUpload(S3TypeEnum.DYNAMIC, testName.getMethodName(), uploadId);
        single.doOnSuccess(m -> abortMultipartUploadResponse[0] = m)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertEquals(204, abortMultipartUploadResponse[0].sdkHttpResponse().statusCode());
    }

    // helpers
    public PutObjectResponse putObjectForTesting(byte[] bytes, S3Options s3Options, String keySuffix) {
        final PutObjectResponse[] out = {null};
        final Throwable[] err = {null};
        Single<PutObjectResponse> single = s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testName.getMethodName() + keySuffix, bytes, s3Options);
        single.doOnSuccess(jo -> out[0] = jo)
                .doOnError(t -> err[0] = t)
                .test().awaitCount(1);
        Assert.assertNull(err[0]);
        Assert.assertEquals(200, out[0].sdkHttpResponse().statusCode());
        return out[0];
    }

    public PutObjectResponse putObjectForTesting(byte[] bytes, S3Options s3Options) {
        return putObjectForTesting(bytes, s3Options, "");
    }
}