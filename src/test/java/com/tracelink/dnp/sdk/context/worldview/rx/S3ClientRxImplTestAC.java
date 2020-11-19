package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBaseAC;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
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
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tests for the S3ClientImpl class with Access Controls enabled
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTestAC extends S3ClientTestBaseAC {

    static String appName = "s3ClientApp-Tester";
    static String dataspace = "default";

    private static S3ClientRxImpl clientUnderTest1, clientUnderTest2;

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientsUnderTest() throws Exception {
        MeterRegistry registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        // init s3 metric registry
        s3MetricRegistry = new S3MetricRegistry(S3ClientImpl.class, appName);

        // load schemas
        List<String> schemas = new ArrayList<>();
        String userSchemaStr = ResourceUtils.loadResource("s3/schemas/user-schema.json");
        schemas.add(userSchemaStr);

        schemaValidator = new SchemaValidator();
        Try.run(() -> {
            // init schema validator
            schemaValidator.loadSchema(schemaValidator.toRegistryInfoList(schemas).get());
        }).onFailure(throwable -> {
            System.out.println("Failed to initialize SchemaValidator");
        });

        // mock event headers
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(client1_networkNodeId1);

        Headers headersMock = Mockito.mock(Headers.class);

        DnpContextRx dnpContextRxMock = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        PolicyClientRx dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextRxMock.log()).thenReturn(contextLogger);

        Mockito.when(dnpPolicyClientRxImplMock.verify("worldview.presignedURLpolicy")).thenReturn(Single.just(true));
        Mockito.when(dnpPolicyClientRxImplMock.verify("policy that returns false")).thenReturn(Single.just(false));
        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);


        TLAuthzTokenClient tokenClientMock = Mockito.mock(TLAuthzTokenClient.class);
        boolean isLinkingOn = true;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn,
                                                                    linkingOffObjectTypes);

        S3ClientRxImpl client = new S3ClientRxImpl(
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


        Map<String, String> metadata = new HashMap<>();
        metadata.put("schemaId", "user-schema.json");
        metadata.put("objectTypeSchemaVersion", "1");
        metadata.put("ownerId", "tracelink");
        metadata.put("partnerNodeId", client1_networkNodeId1);

        clientUnderTest1 = PowerMockito.spy(client);
        PowerMockito.doReturn(true)
                .when((BaseS3Client) clientUnderTest1, "hasOwnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(true)
                .when((BaseS3Client) clientUnderTest1, "hasPartnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(Single.just(metadata))
                .when(clientUnderTest1, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());


        clientUnderTest2 = PowerMockito.spy(client);
        PowerMockito.doReturn(false)
                .when((BaseS3Client) clientUnderTest2, "hasOwnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(false)
                .when((BaseS3Client) clientUnderTest2, "hasPartnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(Single.just(metadata))
                .when(clientUnderTest2, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());


    }

    @Test
    public void testPutAndCopyObject_hasAccess() {
        System.out.println("-- testPutAndCopyObject_hasAccess --");
        String testKey = "testPutAndCopyObject_hasAccess";
        String testKeyCopy = "testPutAndCopyObject_hasAccess_copy";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutAndCopyObject_hasAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println("Result = " + response.copyObjectResult().eTag());
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testPutAndCopyObject_hasAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println("Result = " + response.getMap());
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                    System.out.println(String.format("Error in testPutAndCopyObject_hasAccess, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out3[0]);      // expecting the result
        Assert.assertNull(err3[0]);
    }

    @Test
    public void testPutAndCopyObject_hasNoAccess() {
        System.out.println("-- testPutAndCopyObject_hasNoAccess --");
        String testKey = "testPutAndCopyObject_hasNoAccess";
        String testKeyCopy = "testPutAndCopyObject_hasNoAccess_copy";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutAndCopyObject_hasNoAccess, key:%s, error:%s", testKey, throwable));
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // try to copy the object
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest2.copyObject(S3TypeEnum.DYNAMIC, testKey, S3TypeEnum.DYNAMIC, testKeyCopy)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Result = " + response.copyObjectResult().eTag());
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Expected - Error in testPutAndCopyObject_hasNoAccess, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);  // expecting to throw access denied exception
        Assert.assertTrue(err2[0] instanceof AccessDeniedException);
    }

    @Test
    public void testPutAndGetModeledObject_hasAccess() {

        System.out.println("-- testPutAndGetModeledObject_hasAccess --");
        String testKey = "testPutAndGetModeledObject_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutAndGetModeledObject_hasAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println("Result = " + response.getMap());
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testPutAndGetModeledObject_hasAccess, key:%s, error:%s", testKey, throwable));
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
        Assert.assertFalse(empty2[0]);
    }

    @Test
    public void testPutAndGetModeledObject_hasNoAccess() {
        System.out.println("-- testPutAndGetModeledObject_hasNoAccess --");
        String testKey = "testPutAndGetModeledObject_hasNoAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutAndGetModeledObject_hasNoAccess, key:%s, error:%s", testKey, throwable));
                    Assert.fail();
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out1[0]);
        Assert.assertNull(err1[0]);

        // try to get the object -> should return null
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        final Boolean[] empty2 = {false};
        clientUnderTest2.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Result = " + response.getMap());
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testPutAndGetModeledObject_hasNoAccess, key:%s, error:%s", testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);         // expecting null
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testPutObjectAndGetMetadata_hasAccess() {
        System.out.println("-- testPutObjectAndGetMetadata_hasAccess --");
        String testKey = "testPutObjectAndGetMetadata_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutObjectAndGetMetadata_hasAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println("Result = " + response);
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testPutObjectAndGetMetadata_hasAccess, key:%s, error:%s", testKey, throwable));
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
    public void testPutObjectAndGetMetadata_hasNoAccess() {
        System.out.println("-- testPutObjectAndGetMetadata_hasNoAccess --");
        String testKey = "testPutObjectAndGetMetadata_hasNoAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutObjectAndGetMetadata_hasNoAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println("Result = " + response);
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testPutObjectAndGetMetadata_hasNoAccess, key:%s, error:%s", testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty2[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);             // expecting null
        Assert.assertNull(err2[0]);
        Assert.assertTrue(empty2[0]);
    }

    @Test
    public void testUpdateAndGetModeledData_hasAccess() {
        System.out.println("-- testUpdateAndGetModeledData_hasAccess --");
        String testKey = "testUpdateAndGetModeledData_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testUpdateAndGetModeledData_hasAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testUpdateAndGetModeledData_hasAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println("Result = " + response.getMap());
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                    System.out.println(String.format("Error in getting testUpdateAndGetModeledData_hasAccess, key:%s, error:%s",
                            testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty3[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out3[0]);          // expecting the result
        Assert.assertNull(err3[0]);
    }

    @Test
    public void testUpdateAndGetModeledData_hasNoAccess() {
        System.out.println("-- testUpdateAndGetModeledData_hasNoAccess --");
        String testKey = "testUpdateAndGetModeledData_hasNoAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testUpdateAndGetModeledData_hasNoAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testUpdateAndGetModeledData_hasNoAccess, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);          // expecting to fail

    }

    @Test
    public void testPutAndDeleteModeledData_hasAccess() {
        System.out.println("-- testPutAndDeleteModeledData_hasAccess --");
        String testKey = "testPutAndDeleteModeledData_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutAndDeleteModeledData_hasAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println(String.format("Error in testPutAndDeleteModeledData_hasAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println("Result = " + response.getMap());
                })
                .doOnError(throwable -> {
                    err3[0] = throwable;
                    System.out.println(String.format("Error in getting testPutAndDeleteModeledData_hasAccess, key:%s, error:%s",
                            testKey, throwable));
                })
                .isEmpty()
                .map(isEmpty -> {
                    empty3[0] = isEmpty;
                    System.out.println("empty? = " + isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);
        Assert.assertNull(out3[0]);
        Assert.assertNotNull(err3[0]);              // expecting to fail
    }

    @Test
    public void testPutAndDeleteModeledData_hasNoAccess() {
        System.out.println("-- testPutAndDeleteModeledData_hasNoAccess --");
        String testKey = "testPutAndDeleteModeledData_hasNoAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    out1[0] = response;
                    Assert.assertNotNull(response);
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err1[0] = throwable;
                    System.out.println(String.format("Error in testPutAndDeleteModeledData_hasNoAccess, key:%s, error:%s", testKey, throwable));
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
                    System.out.println(String.format("Added %s, eTag = %s", testKey, response.eTag()));
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testPutAndDeleteModeledData_hasNoAccess, key:%s, error:%s", testKey, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);          // expecting to fail

    }


    @Test
    public void testDeleteObjects_hasAccess() {
        System.out.println("-- testDeleteObjects_hasAccess --");
        List<String> testKeys = new ArrayList<>();

        // put 10 test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-" + i;
            testKeys.add(key);
            clientUnderTest1.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out1[0] = response;
                        System.out.println("Added key - " + key);
                    })
                    .doOnError(throwable -> {
                        err1[0] = throwable;
                        System.out.println(String.format("Error in testDeleteObjects_hasAccess, key:%s, error:%s", key, throwable));
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out1[0]);
            Assert.assertNull(err1[0]);
        }

        // delete the test objects
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest1.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Deleted Keys = ");
                    response.forEach(System.out::println);
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testDeleteObjects_hasAccess, key:%s, error:%s", testKeys, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);                              // expecting delete result
        Assert.assertEquals(((List) out2[0]).size(), 10);   // expecting no. of deleted keys to be 10
        Assert.assertNull(err2[0]);

        // try to get a deleted object - should fail (not found)
        final byte[][] out3 = {null};
        final Throwable[] err3 = {null};
        clientUnderTest1.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0))
                .doOnSuccess(result -> {
                    out3[0] = result;
                    System.out.println(String.format("Result = %s", result));
                })
                .doOnError(throwable -> {
                    System.out.println(String.format("EXPECTED - Error in testDeleteObjects_hasAccess, key:%s, error:%s",
                            testKeys.get(0), throwable));
                    err3[0] = throwable;
                }).test().awaitCount(1);
        Assert.assertNull(out3[0]);
        Assert.assertNotNull(err3[0]);          // expecting to fail
    }

    @Test
    public void testDeleteObjects_hasNoAccess() {
        System.out.println("-- testDeleteObjects_hasNoAccess --");
        List<String> testKeys = new ArrayList<>();

        // put 10 test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-" + i;
            testKeys.add(key);
            clientUnderTest2.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out1[0] = response;
                        System.out.println("Added key - " + key);
                    })
                    .doOnError(throwable -> {
                        err1[0] = throwable;
                        System.out.println(String.format("Error in testDeleteObjects_hasNoAccess, key:%s, error:%s", key, throwable));
                    })
                    .test().awaitCount(1);
            Assert.assertNotNull(out1[0]);
            Assert.assertNull(err1[0]);
        }

        // delete the test objects -> should throw access denied exception
        final Object[] out2 = {null};
        final Throwable[] err2 = {null};
        clientUnderTest2.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .doOnSuccess(response -> {
                    out2[0] = response;
                    System.out.println("Deleted Keys = ");
                    response.forEach(System.out::println);
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testDeleteObjects_hasNoAccess, key:%s, error:%s", testKeys, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNull(out2[0]);
        Assert.assertNotNull(err2[0]);              // expecting to fail
    }

    @Test
    public void testListObjects_hasAccess() {
        System.out.println("-- testListObjects_hasAccess --");
        List<String> testKeys = new ArrayList<>();

        // put 10 test object
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-to-list/" + i;
            testKeys.add(key);
            clientUnderTest1.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out1[0] = response;
                        System.out.println("Added key - " + key);
                    })
                    .doOnError(throwable -> {
                        err1[0] = throwable;
                        System.out.println(String.format("Error in testListObjects_hasAccess, key:%s, error:%s", key, throwable));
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
                    System.out.println("Listed Keys = ");
                    response.contents().forEach(s3Object -> {
                        System.out.println(s3Object.key());
                    });
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testListObjects_hasAccess, key:%s, error:%s", testKeys, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting list objects response
        Assert.assertEquals(((ListObjectsV2Response) out2[0]).contents().size(), 10); // expecting 10 objects
        Assert.assertNull(err2[0]);
    }

    @Test
    public void testListObjects_hasNoAccess() {
        System.out.println("-- testListObjects_hasNoAccess --");
        List<String> testKeys = new ArrayList<>();

        // put 10 test objects
        final Object[] out1 = {null};
        final Throwable[] err1 = {null};
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-to-list-which-has-no-access/" + i;
            testKeys.add(key);
            clientUnderTest2.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, key, key.getBytes(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        out1[0] = response;
                        System.out.println("Added key - " + key);
                    })
                    .doOnError(throwable -> {
                        err1[0] = throwable;
                        System.out.println(String.format("Error in testListObjects_hasAccess, key:%s, error:%s", key, throwable));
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
                    System.out.println("Listed Keys = ");
                    response.contents().forEach(s3Object -> {
                        System.out.println(s3Object.key());
                    });
                })
                .doOnError(throwable -> {
                    err2[0] = throwable;
                    System.out.println(String.format("Error in testListObjects_hasAccess, key:%s, error:%s", testKeys, throwable));
                })
                .test().awaitCount(1);
        Assert.assertNotNull(out2[0]);          // expecting list objects response, but empty
        Assert.assertEquals(0, ((ListObjectsV2Response) out2[0]).contents().size()); // expecting 0 objects
        Assert.assertNull(err2[0]);
    }

    // helper method
    public JsonObject getJsonObject() {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 1)
                .put("data", new JsonObject()
                        .put("partnerNodeId", client1_networkNodeId1)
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

}