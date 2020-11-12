package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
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
public class S3ClientRxImplTestAC_LinkingOffObjects extends S3ClientTestBaseAC {

    static String appName = "s3ClientApp-Tester";
    static String dataspace = "default";

    private static S3ClientRxImpl clientUnderTest2;

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientsUnderTest() throws Exception {
        MeterRegistry registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        // init s3 metric registry
        s3MetricRegistry = new S3MetricRegistry(S3ClientRxImplTestAC_LinkingOffObjects.class, appName);

        // load schemas
        List<String> schemas = new ArrayList<>();
        String userSchemaStr = ResourceUtils.loadResource("s3/schemas/user-schema.json");
        String dogSchemaStr = ResourceUtils.loadResource("s3/schemas/dog-schema.json");
        schemas.add(userSchemaStr);
        schemas.add(dogSchemaStr);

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

        boolean isLinkingOn = true;
        Set<String> linkingOffObjectTypes = new HashSet<>();
        linkingOffObjectTypes.add("dog-schema");

        TLAuthzTokenClient tokenClientMock = Mockito.mock(TLAuthzTokenClient.class);
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes);

        DnpPolicyClientRxImpl dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);

        // s3ClientRxUnderTest = new S3ClientRxFactory(dnpContextRxMock, moduleContext,Vertx.vertx()).createClient();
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
        metadata.put("schemaId", "dog-schema.json");
        metadata.put("objectTypeSchemaVersion", "1");
        metadata.put("ownerId", "tracelink");
        metadata.put("objectType", "dog-schema");
        metadata.put("partnerNodeId", client1_networkNodeId1);

        clientUnderTest2 = PowerMockito.spy(client);
        PowerMockito.doReturn(true)
                .when((BaseS3Client) clientUnderTest2, "hasOwnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(false)
                .when((BaseS3Client) clientUnderTest2, "hasPartnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(Single.just(metadata))
                .when(clientUnderTest2, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void testPutAndGetModeledObject_hasNoAccess_LinkingOffObject() throws Exception {
        System.out.println("-- testPutAndGetModeledObject_hasNoAccess_LinkingOffObject --");
        String testKey = "testPutAndGetModeledObject_hasNoAccess_LinkingOffObject";

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "dog-schema.json")
                .put("objectTypeSchemaVersion", 1)
                .put("objectType", "dog-schema")
                .put("data", new JsonObject()
                        .put("partnerNodeId", client1_networkNodeId1)
                        .put("name", "Snoopy")
                        .put("breed", "Shih-tzu"));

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
                    System.out.println(String.format("Error in testPutAndGetModeledObject_hasNoAccess_LinkingOffObject, key:%s, error:%s", testKey, throwable));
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
                    System.out.println(String.format("Error in testPutAndGetModeledObject_hasNoAccess_LinkingOffObject, key:%s, error:%s", testKey, throwable));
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
}