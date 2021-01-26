package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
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

/**
 * Tests for the S3ClientImpl class with Access Controls enabled
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTestAC_Disabled extends S3ClientTestBaseAC {

    private String appName = "s3ClientApp-Tester";
    private String dataspace = "default";
    private String testKey = "testPutAndGetModeledObject_hasNoAccess_disabledAC";

    /**
     * Create the s3Client to be tested
     */
    public S3ClientRx createS3ClientsUnderTest(boolean isAccessControlsDisabled) throws Exception {
        MeterRegistry registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        // init s3 metric registry
        s3MetricRegistry = new S3MetricRegistry(S3ClientRxImplTestAC_Disabled.class, appName);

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
            Assert.fail("Unable to load schemas to schema validator");
        });

        // mock event headers
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);

        boolean isLinkingOn = true;

        TLAuthzTokenClient tokenClientMock = null;
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, new HashSet<>(), isAccessControlsDisabled);

        DnpPolicyClientRxImpl dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);

        return new S3ClientRxImpl(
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

    }

    @Test
    public void testPutAndGetModeledObject_enabledAC_hasNoAccess () throws Exception {
        S3ClientRx clientUnderTest = createS3ClientsUnderTest(false);
        TestResult testResult = testPutAndGetModeledObject(clientUnderTest);
        Assert.assertTrue(testResult.getEmpty());
        Assert.assertNull(testResult.getException());

        S3ClientRx cleanUpClient = createS3ClientsUnderTest(true);
        Assert.assertTrue(cleanUpClient.deleteObject(S3TypeEnum.DYNAMIC, testKey).blockingGet());
    }

    @Test
    public void testPutAndGetModeledObject_disabledAC_hasAccess () throws Exception {
        S3ClientRx clientUnderTest = createS3ClientsUnderTest(true);
        TestResult testResult = testPutAndGetModeledObject(clientUnderTest);
        Assert.assertNotNull(testResult.getResult());
        Assert.assertNull(testResult.getException());

        Assert.assertTrue(clientUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey).blockingGet());

    }

    public TestResult testPutAndGetModeledObject(S3ClientRx clientUnderTest) throws Exception {

        JsonObject jsonObject = new JsonObject()
                .put("schemaId", "dog-schema.json")
                .put("objectTypeSchemaVersion", 1)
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
                .test().awaitCount(1);
        return new TestResult(out2[0], err2[0], empty2[0]);
    }
}