package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.solution.rx.SolutionClientRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBaseAC;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * Tests for the S3ClientImpl class with Access Controls enabled
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxImplTestAC_LinkingDisabled extends S3ClientTestBaseAC {

    private final String appName = "s3ClientApp-Tester";
    private final String dataspace = "default";
    static String solutionId = "solutionId";
    private final String testKey = "testPutAndGetModeledObject_Linking";

    public S3ClientRx createS3ClientsUnderTest(boolean isLinkingOn, Set<String> linkingOffObjectTypes) throws Exception {
        MeterRegistry registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        // init s3 metric registry
        worldviewMetricRegistry = new WorldviewMetricRegistry(S3ClientRxImplTestAC_LinkingDisabled.class, appName);

        // load schemas
        List<String> schemas = new ArrayList<>();
        String userSchemaStr = ResourceUtils.loadResource("s3/schemas/user-schema.json");
        String dogSchemaStr = ResourceUtils.loadResource("s3/schemas/dog-schema.json");
        schemas.add(userSchemaStr);
        schemas.add(dogSchemaStr);

        schemaValidator = new SchemaValidator(SchemaType.S3);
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

        TLAuthzTokenClient tokenClientMock = null;
        EventClientRx eventClientRxMock = Mockito.mock(EventClientRx.class);
        SolutionClientRx solutionClientRxMock = Mockito.mock(SolutionClientRx.class);
        Mockito.when(solutionClientRxMock.id())
                .thenReturn(Single.just(solutionId));

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn,
                linkingOffObjectTypes, contextLogger);

        DnpPolicyClientRxImpl dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);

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
                solutionClientRxMock,
                eventClientRxMock,
                messageClientRxMock,
                false,
                wvAccessControls,
                contextLogger,
                moduleContext);

        S3ClientRxImpl clientUnderTest = Mockito.spy(s3ClientRx);

        Pair<Map<Pair<String, String>, TLCustomizationCache.Customization>, List<String>> mockResultFromTLCache = new MutablePair<>();
        PowerMockito.doReturn(Single.just(mockResultFromTLCache))
                .when((BaseS3Client) clientUnderTest, "getLatestCustomizationFromCache",
                        Mockito.anyString(), Mockito.anyString(), Mockito.any(EventClientRx.class));

        S3ClientRxImpl s3ClientRxMock = Mockito.spy(s3ClientRx);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("schemaId", "dog-schema.json");
        metadata.put("schemaVersion", "1");
        metadata.put("objectType", "dog-schema");
        metadata.put("ownerId", ownerId);
        PowerMockito.doReturn(Single.just(metadata))
                .when(s3ClientRxMock, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        return s3ClientRxMock;
    }

    @Test
    public void testPutAndGetModeledObject_LinkingOnTrue_hasNoAccess() throws Exception {
        S3ClientRx clientUnderTest = createS3ClientsUnderTest(true, Sets.newHashSet());
        TestResult testResult = testPutAndGetModeledObject(clientUnderTest);
        Assert.assertTrue(testResult.getEmpty());
        Assert.assertNull(testResult.getException());

        S3ClientRx cleanUpS3Client = createS3ClientsUnderTest(false, Sets.newHashSet());
        cleanUpS3Client.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test().awaitCount(1).assertValue(true);
    }

    @Test
    public void testPutAndGetModeledObject_LinkingOnFalse_hasAccess() throws Exception {
        S3ClientRx clientUnderTest = createS3ClientsUnderTest(false, Sets.newHashSet());
        TestResult testResult = testPutAndGetModeledObject(clientUnderTest);
        Assert.assertNotNull(testResult.getResult());
        Assert.assertNull(testResult.getException());

        clientUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test().awaitCount(1).assertValue(true);

    }

    @Test
    public void testPutAndGetModeledObject_LinkingOffObject_hasAccess() throws Exception {
        Set<String> linkingOffObjectTypes = new HashSet<>();
        linkingOffObjectTypes.add("dog-schema.json");

        S3ClientRx clientUnderTest = createS3ClientsUnderTest(true, linkingOffObjectTypes);
        TestResult testResult = testPutAndGetModeledObject(clientUnderTest);
        Assert.assertNotNull(testResult.getResult());
        Assert.assertNull(testResult.getException());

        clientUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .test().awaitCount(1).assertValue(true);
    }

    private TestResult testPutAndGetModeledObject(S3ClientRx clientUnderTest) {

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

}