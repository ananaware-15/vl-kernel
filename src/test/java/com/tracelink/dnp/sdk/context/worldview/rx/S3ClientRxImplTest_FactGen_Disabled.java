package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doAnswer;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

//@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Context.class, Clients.class, MPFS3HelperImpl.class, MessageClientBase.class, ProducerRegistry.class,
        MPFConfigRetrieverRegistry.class, KafkaProducer.class, Producer.class, MPFMessagePipelineManagerRegistry.class})
public class S3ClientRxImplTest_FactGen_Disabled extends S3ClientTestBase {

    static S3ClientRxImpl s3ClientRxUnderTest;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";

    private static MeterRegistry registry;
    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static TLAuthzTokenClient tokenClientMock;
    private static EventHeaders eventHeadersMock;

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3HelperImpl mpfs3HelperImpl;
    private static KafkaProducer kafkaProducer;
    private static Producer producer;
    private static ProducerRegistry producerRegistry;
    private static MessageClientRxImpl messageClientRxUnderTest;
    private static Vertx vertx;

    private static int totalFactMessagesPublished = 0;

    @Before
    public void beforeEach() throws Exception {
        initMocks();

        // init s3 metric registry
        S3MetricRegistry s3MetricRegistry = new S3MetricRegistry(S3ClientImpl.class, appName);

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
        });

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes);

        MessageClientRxImpl messageClientRx = new MessageClientRxImpl(contextLogger,
                createMockHeadersInternalRequestHeaderV2(),
                moduleContext,
                vertx);
        messageClientRxUnderTest = spy(messageClientRx);

        S3ClientRxImpl s3ClientRx = new S3ClientRxImpl(
                Vertx.vertx(),
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                s3MetricRegistry,
                schemaValidator,
                dnpPolicyClientRxImplMock,
                messageClientRxUnderTest,
                true,
                wvAccessControls,
                contextLogger);

        s3ClientRxUnderTest = spy(s3ClientRx);

        doAnswer(invocationOnMock -> {
            totalFactMessagesPublished++;
            return invocationOnMock.getArgument(0);
        }).when(s3ClientRxUnderTest).publishFactMessageRx(any(PipelineRequestContextPack.class));
    }

    @Test
    public void testPutAndGetObject() throws WvClientException {
        String testKey = "testPutAndGetObject";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        JsonObject jsonObject = getTestObject();

        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .isEmpty()
                .map(isEmpty -> {
                    if (isEmpty) {
                        Assert.fail();
                    }
                    return isEmpty;
                })
                .test().awaitCount(1).assertNoErrors();

        int expectedFactMessagesPublishedInThisTest = 0;    // fact generation is disabled
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);
    }

    @Test
    public void testPutAndUpdateObject() throws Exception {
        String testKey = "testPutAndUpdateObject";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        JsonObject jsonObject1 = getTestObject();

        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        JsonObject jsonObject2 = getTestObject2();

        // update the object
        s3ClientRxUnderTest.updateModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject2, S3Options.builder().build())
                .doOnSuccess(Assert::assertNotNull)
                .doOnError(throwable -> {
                    throwable.printStackTrace();
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .isEmpty()
                .map(isEmpty -> {
                    if (isEmpty) {
                        Assert.fail();
                    }
                    return isEmpty;
                })
                .test().awaitCount(1).assertNoErrors();

        int expectedFactMessagesPublishedInThisTest = 0;    // fact generation is disabled
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);
    }

    @Test
    public void testPutAndDeleteObject() throws Exception {
        String testKey = "testPutAndDeleteObject";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        JsonObject jsonObject1 = getTestObject();

        // put the object
        s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject1, S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // update the object
        s3ClientRxUnderTest.deleteObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertTrue(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        // get the object
        s3ClientRxUnderTest.getModeledObject(S3TypeEnum.DYNAMIC, testKey)
                .doOnSuccess(response -> {
                    Assert.fail();
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .isEmpty()
                .map(isEmpty -> {
                    Assert.assertTrue(isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1).assertNoErrors();

        int expectedFactMessagesPublishedInThisTest = 0;    // fact generation is disabled
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);
    }

    @Test
    public void testPutAndDeleteObjects() {
        List<String> testKeys = new ArrayList<>();
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        // put 10 test objects
        for (int i = 0; i < 10; i++) {
            String key = "my-test-key-" + i;
            testKeys.add(key);
            s3ClientRxUnderTest.putModeledObject(S3TypeEnum.DYNAMIC, key, getTestObject(), S3Options.builder().build())
                    .doOnSuccess(response -> {
                        Assert.assertNull(response);
                    })
                    .doOnError(throwable -> {
                        Assert.assertNull(throwable);
                    })
                    .test().awaitCount(1);
        }

        // delete the test objects
        s3ClientRxUnderTest.deleteObjects(S3TypeEnum.DYNAMIC, testKeys)
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                    Assert.assertEquals(10, response.size());
                })
                .doOnError(throwable -> {
                    Assert.assertNull(throwable);
                })
                .test().awaitCount(1);

        // try to get a deleted object - expecting to fail (key not found)
        s3ClientRxUnderTest.getUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKeys.get(0))
                .doOnSuccess(result -> {
                    Assert.assertNull(result);
                })
                .doOnError(throwable -> {
                    Assert.assertNull(throwable);
                })
                .isEmpty()
                .map(isEmpty -> {
                    Assert.assertTrue(isEmpty);
                    return isEmpty;
                })
                .test().awaitCount(1);

        int expectedFactMessagesPublishedInThisTest = 0;    // fact generation is disabled
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);
    }

    @Test
    public void testPutUnmodeledObject() {
        String testKey = "testPutUnmodeledObject";
        int factMessagesPublishedPriorToThisTest = totalFactMessagesPublished;

        // put the object
        s3ClientRxUnderTest.putUnmodeledObjectAsBytes(S3TypeEnum.DYNAMIC, testKey, testKey.getBytes(), S3Options.builder().build())
                .doOnSuccess(response -> {
                    Assert.assertNotNull(response);
                })
                .doOnError(throwable -> {
                    Assert.fail();
                })
                .test().awaitCount(1).assertNoErrors();

        int expectedFactMessagesPublishedInThisTest = 0;    // fact messages are not generated for unmodeled objects
        Assert.assertEquals(factMessagesPublishedPriorToThisTest + expectedFactMessagesPublishedInThisTest, totalFactMessagesPublished);
    }

    private JsonObject getTestObject() {
        return new JsonObject()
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
    }

    private JsonObject getTestObject2() {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("objectTypeSchemaVersion", 1)
                .put("dataVersion", 123)
                .put("description", "hello world")
                .put("data", new JsonObject()
                        .put("firstName", "Mickey")
                        .put("lastName", "Mouse")
                        .put("phone", "1234567890")
                        .put("email", "mickey@mouse.com")
                        .put("address", new JsonObject()
                                .put("addressLine1", "456 New Street")
                                .put("addressLine2", "Suite 500")
                                .put("city", "Cambridge")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );
    }


    private static void initMocks() throws Exception {

        registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(ownerId);

        dnpContextRxMock = Mockito.mock(DnpContextRx.class);
        dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);
        Headers headersMock = Mockito.mock(Headers.class);
        Mockito.when(dnpContextRxMock.headers()).thenReturn(headersMock);
        Mockito.when(headersMock.event()).thenReturn(eventHeadersMock);
        Mockito.when(dnpContextRxMock.log()).thenReturn(contextLogger);

        Mockito.when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);

        tokenClientMock = mockOwnerMemberships(ownerId, appName);
        Mockito.when(tokenClientMock.getNetworkNodeId()).thenReturn(ownerId);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.fromConfig(config);
        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.getConfigForAppMesssageInfo(anyString()))
                .thenReturn(Single.just(MPFBaseUtil.getMockAppMessageInfo()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.FACT_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageService()));

        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);
        when(mpfConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);
        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        kafkaProducer = mock(KafkaProducer.class);
        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn(kafkaProducer);

        producerRegistry = mock(ProducerRegistry.class);
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));

        TLMessagePipelineManager messagePipelineManager = mock(TLMessagePipelineManager.class);
        when(messagePipelineManager.start()).thenReturn(Completable.complete());

        mockStatic(MPFMessagePipelineManagerRegistry.class);
        MPFMessagePipelineManagerRegistry msgPipelineManagerRegistry = mock(MPFMessagePipelineManagerRegistry.class);
        when(msgPipelineManagerRegistry.getTlMessagePipelineManager()).thenReturn(messagePipelineManager);
        when(MPFMessagePipelineManagerRegistry.getInstance()).thenReturn(msgPipelineManagerRegistry);

        Whitebox.setInternalState(mpfConfigRetrieverRegistry, "initialized", true);
        Whitebox.setInternalState(producerRegistry, "initialized", true);
        Whitebox.setInternalState(messagePipelineManager, "started", true);

        mpfs3HelperImpl = mock(MPFS3HelperImpl.class);
        MPFKafkaMessageInternal kafkaMessageInternal = createMockDeciderMPFKafkaMessageInternal();
        MessageInternal messageInternal = createMockDeciderMessageInternal();
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class)))
                .thenReturn(Single.just(kafkaMessageInternal));
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class)))
                .thenReturn(Single.just(messageInternal));

        mockStatic(MPFS3HelperImpl.class);
        whenNew(MPFS3HelperImpl.class).withAnyArguments().thenReturn(mpfs3HelperImpl);

        producer = mock(Producer.class);
        doNothing().when(producer).sendOffsetsToTransaction(any(Map.class), anyString());
    }

}