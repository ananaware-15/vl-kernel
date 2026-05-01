/*
 *  Copyright (C) 2026. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.adapter;

import com.tracelink.dnp.adminutils.memcached.TLMemcachedClient;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientConfig;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientProvider;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientRegistry;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFPoisonMessageException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ApplicationManagerFetchAppMessageInfoResponseV6;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpActivityProcessorRxV2Test;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderProcessorRxV2;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MetricUtils;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_BATCH_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_CLIENT_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder.MESSAGE_STATE_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONTEXTUAL_OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DEAD_LETTER_QUEUE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.LICENSE_PLATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MOCK_APPLICATION_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockAppMessageInfo;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_AUTHZ_TOKEN;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_MPF_MESSAGE_STATE_EXPIRY;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MessageAdapterV1.
 * <p>
 * Create 04NOV2021
 *
 * @author alyman
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFS3Helper.class, MessageAdapterV2Impl.class, ClassLoader.class, TLAuthzTokenFactory.class,
        PrefixLookupManager.class, VaultKeyLoader.class, KafkaOutboundMessageWrapper.class, MessageUtils.class,
        Utils.class, MPFErrorHandlingUtil.class, MPFRedisClient.class, TLMemcachedClientRegistry.class})
public class MessageAdapterV2ImplTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Helper mpfs3HelperImpl;

    private Message outgoingMessage;
    private Message incomingMessage;
    private static MessageAdapterV2Impl spiedMessageAdapter;
    private DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor;
    private TLDeciderTest handler;
    private static TLMessagePipelineManager pipelineManager;
    int maxMessageProcessingTimeInMins = 60;
    private TLMemcachedClient memcachedClient;

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTest
            implements TLDeciderMessageHandlerRxV2<SingleMessage<MPFBaseUtil.MessagePayload>> {
        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                        SingleMessage<MPFBaseUtil.MessagePayload> payload) {
            System.out.println("processMessage v2.");
            return null;
        }
    }

    public static class DeciderTestProcessorV2 extends DnpDeciderProcessorRxV2 {

        String name;

        public DeciderTestProcessorV2(DnpMessageProcessorV2Builder messageProcessorBuilder, String name) {
            super(messageProcessorBuilder);
            this.name = name;
        }

        @Override
        protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
                MPFIntermediateMessageV2 intermediateMessage, T payload) {
            TLDeciderReturnV2 deciderReturn = new TLDeciderReturnV2()
                    .withRequest(new TLRequestMessageV2()
                            .withMessageService(DECIDER_MESSAGE_SERVICE)
                            .withMessageType(DECIDER_MESSAGE_TYPE)
                            .withPayload(new HelloResponse())
                    ).withFact(new TLFactMessageV2()
                            .withMessageType(FACT_MESSAGE_TYPE)
                            .withPayload(new HelloResponse()));

            return Single.just(deciderReturn);
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public String getFQN() {
            return name;
        }
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MessageAdapterV2ImplTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MessageAdapterV2ImplTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();

        Vertx vertx = Vertx.vertx();
        MPFRedisClient mpfRedisClient = mock(MPFRedisClient.class);
        ActionFetchMessageTopicMessageTopicTypeDef topicTypeDef = new ActionFetchMessageTopicMessageTopicTypeDef()
                .withNumberPartitions(2)
                .withPartitionGroups(List.of(new PartitionGroup().withName("myPg")));
        when(mpfRedisClient.rxGetHashFieldValue(eq("MESSAGE_TOPICS_TABLE"), anyString()))
                .thenReturn(Single.just(Json.encode(topicTypeDef)));
        mockStatic(MPFRedisClient.class);
        when(MPFRedisClient.getInstance()).thenReturn(mpfRedisClient);
        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV6.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        DnpContextRxImpl contextMock = mock(DnpContextRxImpl.class);
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.dataSpace()).thenReturn("default");
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        when(contextMock.headers()).thenReturn(headers);

        handler = new TLDeciderTest();
        pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        when(pipelineManager.getContextLogger()).thenReturn(UnitTestUtils.createUnitTestLogger(getClass()));
        when(pipelineManager.getTLContext()).thenReturn(contextMock);
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(JsonObject.of(moduleContext.getConfigMap()))
                        .withModuleContext(moduleContext)
                        .withLicensePlate(LICENSE_PLATE)
                        .withScanRecord(createScanRecord(handler))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        outgoingMessage = createMockDeciderMessage(contextLogger);

        dnpBaseDeciderProcessor = spy(new DeciderTestProcessorV2(messageProcessorBuilder,
                PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE));
        doReturn(Single.just(List.of(outgoingMessage))).when(dnpBaseDeciderProcessor)
                .processMessage(any(MPFIntermediateMessageBase.class), any(MPFS3Helper.class));

        TLAuthzTokenClient tlAuthzTokenClient = mock(TLAuthzTokenClient.class);
        when(tlAuthzTokenClient.initialize(anyString())).thenReturn(Single.just(tlAuthzTokenClient));

        TLAuthzTokenFactory tlAuthzTokenFactory = mock(TLAuthzTokenFactory.class);
        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class)))
                .thenReturn(Single.just(tlAuthzTokenClient));

        mockStatic(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(tlAuthzTokenFactory);

        PrefixLookupManager prefixLookupManager = mock(PrefixLookupManager.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(), anyBoolean())).thenReturn(
                Single.just(Pair.of("ownerId", PREFIX)));

        mpfs3HelperImpl = mock(MPFS3Helper.class);
        incomingMessage = createMockDeciderMessage(contextLogger);
        incomingMessage.setMessageService(MOCK_APPLICATION_NAME + ":decider-service-one:v1");

        when(mpfs3HelperImpl.saveMPFMessageToS3(any(Message.class), anyString()))
                .thenReturn(Single.just(getS3IdForMessage()));
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(Message.class), anyString()))
                .thenReturn(Single.just(getS3IdForMessage()));
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(Message.class), anyString()))
                .thenReturn(Single.just(getS3IdForMessage()));
        when(mpfs3HelperImpl.getAndDecodeS3File(anyString(), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(outgoingMessage));

        whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3HelperImpl);

        mockStatic(Utils.class);
        when(Utils.createLogger(anyString(), anyString(), anyString(), any(Class.class), anyString(),
                any(ModuleContext.class))).thenReturn(contextLogger);

        spiedMessageAdapter = spy((MessageAdapterV2Impl) MessageAdapterV2Impl
                .createAdapter(incomingMessage, pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins).blockingGet());

        whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(spiedMessageAdapter);

        memcachedClient = mock(TLMemcachedClient.class);
        TLMemcachedClientProvider provider = mock(TLMemcachedClientProvider.class);
        when(provider.getClient(any(TLMemcachedClientConfig.class))).thenReturn(Single.just(memcachedClient));
        mockStatic(TLMemcachedClientRegistry.class);
        when(TLMemcachedClientRegistry.getProvider()).thenReturn(provider);
    }

    @Test
    public void testUploadToS3Success() {
        mockStatic(MessageUtils.class);
        when(MessageUtils.trimLicensePlateIfNeeded(any(MPFPayloadBase.class), any(ModuleContext.class), any(ContextLogger.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        spiedMessageAdapter.uploadMessagesToS3(List.of(outgoingMessage))
                .test()
                .awaitCount(1)
                .assertValue(Map.of(getS3IdForMessage(), outgoingMessage))
                .assertValue(val -> ((Message) val.get(getS3IdForMessage())).getS3VersionId().equals(VERSION_ID));

        verify(mpfs3HelperImpl, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3HelperImpl, never()).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verifyStatic(MessageUtils.class);
        MessageUtils.trimLicensePlateIfNeeded(any(Message.class), any(ModuleContext.class), any(ContextLogger.class));
    }

    @Test
    public void testUploadToS3FromMessageClient() {
        spiedMessageAdapter.uploadMessageToS3(outgoingMessage)
                .test()
                .awaitCount(1)
                .assertValue(Pair.of(getS3IdForMessage(), outgoingMessage))
                .assertValue(val -> ((Message) val.getRight()).getS3VersionId().equals(VERSION_ID));

        verify(mpfs3HelperImpl, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3HelperImpl, never()).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testUploadPreCreatedMessageToS3FromMessageClient() {
        spiedMessageAdapter.uploadMessageToS3(outgoingMessage)
                .test()
                .awaitCount(1)
                .assertValue(Pair.of(getS3IdForMessage(), outgoingMessage));

        verify(mpfs3HelperImpl, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3HelperImpl, never()).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testUploadToS3SuccessBypassS3() {
        outgoingMessage.withBypassS3(true);
        spiedMessageAdapter.uploadMessagesToS3(List.of(outgoingMessage))
                .test()
                .awaitCount(1)
                .assertValue(Map.of(getS3IdForMessage(), outgoingMessage))
                .assertValue(val -> Objects.isNull(((Message) val.get(getS3IdForMessage())).getS3VersionId()));

        verify(mpfs3HelperImpl, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3HelperImpl, never()).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void testUploadToS3SuccessBypassS3ExceedsSize() {
        outgoingMessage.withBypassS3(true);
        outgoingMessage.setStepName("a".repeat(MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT));
        spiedMessageAdapter.uploadMessagesToS3(List.of(outgoingMessage))
                .test()
                .awaitCount(1)
                .assertValue(Map.of(getS3IdForMessage(), outgoingMessage))
                .assertValue(val -> ((Message) val.get(getS3IdForMessage())).getS3VersionId().equals(VERSION_ID));

        verify(mpfs3HelperImpl, never()).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        verify(mpfs3HelperImpl).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3HelperImpl, never()).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        assertEquals(1, DefaultMetricRegistry.instance(moduleContext)
                .counter(MPFKafkaProducer.class, MetricUtils.MESSAGE_TOO_LARGE_TO_BYPASS_S3_COUNTER,
                        Pair.of(MetricUtils.MESSAGE_TYPE_NAME_TAG, outgoingMessage.getMessageType())).count(), 0.0);
        verify(contextLogger).warn(contains("message will be stored in both Kafka and S3."), eq(outgoingMessage.getMessageType()),
                anyInt(), eq(MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT), eq(outgoingMessage.getS3MessageKey()));
    }

    @Test
    public void testUploadToS3ErrorMessageType() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        spiedMessageAdapter.uploadMessagesToS3(List.of(outgoingMessage))
                .test()
                .awaitCount(1)
                .assertValue(Map.of(outgoingMessage.getS3MessageKey(), outgoingMessage));

        verify(mpfs3HelperImpl, never()).getAndDecodeS3File(anyString(), anyString(), any(ContextLogger.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(any(Message.class), anyString());
    }

    @Test
    public void testUploadToS3ErrorMessageTypeLegacy() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        spiedMessageAdapter.uploadMessagesToS3(List.of(outgoingMessage))
                .test()
                .awaitCount(1)
                .assertValue(Map.of(outgoingMessage.getS3MessageKey(), outgoingMessage));

        verify(mpfs3HelperImpl, never()).getAndDecodeS3File(anyString(), anyString(), any(ContextLogger.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(any(Message.class), anyString());
    }

    @Test
    public void testSkipMessageFromDLQ() {
        incomingMessage.setS3MessageFile("");
        assertTrue(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
    }

    @Test
    public void testSkipErrorResponseWrongApp() {
        spiedMessageAdapter.setSkipMessage(false);
        incomingMessage.setMessageService(DECIDER_MESSAGE_SERVICE);
        incomingMessage.setMessageClass(MPFMessageClass.ERROR_RESPONSE);
        assertTrue(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
    }

    @Test
    public void testSkipMessageMessageState() {
        spiedMessageAdapter.setSkipMessage(false);
        incomingMessage.setMessageClass(MPFMessageClass.FACT);
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());

        incomingMessage.setMessageClass(MPFMessageClass.ACTIVITY_REQUEST);
        assertMessageStateRequest();

        incomingMessage.setMessageClass(MPFMessageClass.DECIDER_REQUEST);
        assertMessageStateRequest();

        incomingMessage.setMessageClass(MPFMessageClass.TRANSACTION_REQUEST);
        assertMessageStateRequest();

        incomingMessage.setMessageClass(MPFMessageClass.ACTIVITY_RESPONSE);
        assertMessageStateResponse();

        incomingMessage.setMessageClass(MPFMessageClass.DECIDER_RESPONSE);
        assertMessageStateResponse();

        incomingMessage.setMessageClass(MPFMessageClass.TRANSACTION_RESPONSE);
        assertMessageStateResponse();

        incomingMessage.setMessageClass(MPFMessageClass.ERROR_RESPONSE);
        assertMessageStateResponse();
    }

    @Test
    public void testSkipMessageSetPriorToMethodCall() {
        spiedMessageAdapter.setSkipMessage(false);
        spiedMessageAdapter.shouldMessageBeSkipped()
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> !val);

        verify(mpfConfigRetriever).useMessageState();
        verify(memcachedClient).get(anyString());

        spiedMessageAdapter.setSkipMessage(true);
        spiedMessageAdapter.shouldMessageBeSkipped()
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(Boolean::booleanValue);

        // Mocks should not have been invoked again
        verify(mpfConfigRetriever).useMessageState();
        verify(memcachedClient).get(anyString());
    }

    @Test
    public void testProcessMessage() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        spiedMessageAdapter.processMessage(outgoingMessage, dnpBaseDeciderProcessor)
                .test()
                .awaitCount(1)
                .assertValue(List.of(outgoingMessage));

        verify(dnpBaseDeciderProcessor).processMessage(any(MPFIntermediateMessageBase.class), any(MPFS3Helper.class));
        assertEquals(1, DefaultMetricRegistry.instance(moduleContext)
                .timer(handler.getClass().getCanonicalName(), MetricUtils.PROCESS_MESSAGE_SUCCESS_TIMER,
                        Pair.of(MetricUtils.MESSAGE_SIZE_TAG, DnpActivityProcessorRxV2Test.SMALL_SIZE_BUCKET)).count(), 0.0);
    }

    @Test
    public void testProcessMessageFailure() {
        outgoingMessage.setTotalMessageSize(1000L * 10000L);
        String expectedBucket = "1.0 MB - 10.0 MB";
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        doReturn(Single.error(new MPFBadRequestException("Mock processing error")))
                .when(dnpBaseDeciderProcessor).processMessage(any(MPFIntermediateMessageV2.class), any(MPFS3Helper.class));
        spiedMessageAdapter.processMessage(outgoingMessage, dnpBaseDeciderProcessor)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class);

        verify(dnpBaseDeciderProcessor).processMessage(any(MPFIntermediateMessageBase.class), any(MPFS3Helper.class));
        assertEquals(1, DefaultMetricRegistry.instance(moduleContext)
                .timer(handler.getClass().getCanonicalName(), MetricUtils.PROCESS_MESSAGE_ERROR_TIMER,
                        Pair.of(MetricUtils.MESSAGE_SIZE_TAG, expectedBucket)).count(), 0.0);
    }

    @Test
    public void testCreateKafkaMessageLargeAndLargeStacks() {
        outgoingMessage.setStepName("a".repeat(10000));
        Map<String, Object> callStack = new HashMap<>();
        for (int i = 0; i < 7; i++) {
            callStack.put(String.valueOf(i), String.join("|", "env" + i, "app" + i, "module-app" + i, "eventName" + i));
        }
        Map<String, Object> expectedKafkaCallStack = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            int fromIndex = i+2;
            expectedKafkaCallStack.put(String.valueOf(i), String.join("|", "env" + fromIndex, "app" + fromIndex, "module-app" + fromIndex, "eventName" + fromIndex));
        }
        List<MessageStackEntry> messageStack = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            messageStack.add(new MessageStackEntry()
                    .withMessageType("type" + i)
                    .withMessageService("service" + i)
                    .withMessageProcessingId("id" + i)
                    .withS3MessageKey("key" + i));
        }
        outgoingMessage.getContext().getHeaders().setStack(callStack);
        outgoingMessage.setStack(messageStack);
        outgoingMessage.setRetrialConfiguration(new MessageRetrialConfiguration()
                .withParkBackOffInSeconds(60)
                .withMaxRetryCount(5));
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessage.clone()).get();
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, new MPFKafkaConfig())
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(val -> !expectedKafkaMessageJson.equals(val.getKafkaMessageJson()))
                .assertValue(val -> null == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getPayload())
                .assertValue(val -> null == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getS3Details())
                // header stacks is small enough to be fully included.
                .assertValue(val -> null == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getStack())
                .assertValue(val -> null != Json.decodeValue(val.getKafkaMessageJson(), Message.class).getRetrialConfiguration())
                .assertValue(val -> 60 == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getRetrialConfiguration().getParkBackOffInSeconds())
                .assertValue(val -> 5 == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getRetrialConfiguration().getMaxRetryCount())                .assertValue(val -> expectedKafkaCallStack.size() == 5)
                .assertValue(val -> expectedKafkaCallStack.equals(Json.decodeValue(val.getKafkaMessageJson(), Message.class).getContext().getHeaders().getStack()))
                .assertValue(val -> null == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getContext().getHeaders().getContext().getAuthzToken())
                .assertValue(val -> Objects.isNull(val.getTargetApplication()));
    }

    @Test
    public void testCreateKafkaMessageLarge() {
        outgoingMessage.setStepName("a".repeat(10000));
        Map<String, Object> callStack = Map.of("0", String.join("|", "env", "app", "module-app", "eventName"));
        outgoingMessage.getContext().getHeaders().setStack(callStack);
        outgoingMessage.setRetrialConfiguration(new MessageRetrialConfiguration()
                .withParkBackOffInSeconds(60)
                .withMaxRetryCount(5));
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessage.clone()).get();
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, new MPFKafkaConfig())
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(val -> !expectedKafkaMessageJson.equals(val.getKafkaMessageJson()))
                .assertValue(val -> null == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getPayload())
                .assertValue(val -> null == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getS3Details())
                // Header stack is small enough to be fully included.
                .assertValue(val -> null == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getStack())
                .assertValue(val -> null != Json.decodeValue(val.getKafkaMessageJson(), Message.class).getRetrialConfiguration())
                .assertValue(val -> 60 == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getRetrialConfiguration().getParkBackOffInSeconds())
                .assertValue(val -> 5 == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getRetrialConfiguration().getMaxRetryCount())
                .assertValue(val -> callStack.equals(Json.decodeValue(val.getKafkaMessageJson(), Message.class).getContext().getHeaders().getStack()))
                .assertValue(val -> null == Json.decodeValue(val.getKafkaMessageJson(), Message.class).getContext().getHeaders().getContext().getAuthzToken())
                .assertValue(val -> Objects.isNull(val.getTargetApplication()));
    }

    @Test
    public void testCreateKafkaMessageSmall() {
        String authZToken = "a".repeat(100);
        Map<String, Object> callStack = Map.of("0", String.join("|", "env", "app", "module-app", "eventName"));
        outgoingMessage.getContext().getHeaders().setStack(callStack);
        Message outgoingMessageClone = outgoingMessage.clone();
        outgoingMessageClone.getPartitionGroupConfiguration().setPartitionGroupName(DEFAULT_PARTITION_GROUP);
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessageClone).get();
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, new MPFKafkaConfig())
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(val -> expectedKafkaMessageJson.equals(val.getKafkaMessageJson()))
                .assertValue(val -> callStack.equals(Json.decodeValue(val.getKafkaMessageJson(), Message.class).getContext().getHeaders().getStack()))
                .assertValue(val -> authZToken.equals(Json.decodeValue(val.getKafkaMessageJson(), Message.class).getContext().getHeaders().getContext().getAuthzToken()))
                .assertValue(val -> Objects.isNull(val.getTargetApplication()));
    }

    @Test
    public void testCreateKafkaMessageConfiguredLimitGreaterThan1Mb() {
        Map<String, Object> configmap = Map.of("kafkaStoragePayloadSize", 1500000);
        ModuleContext mockedModuleContext = mock(ModuleContext.class);
        when(mockedModuleContext.getConfigMap()).thenReturn(configmap);
        Whitebox.setInternalState(spiedMessageAdapter, "moduleContext", mockedModuleContext);

        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, new MPFKafkaConfig())
                .test()
                .assertNoErrors();
        verify(contextLogger).warn(eq("Configured kafkaStoragePayloadSize of {} bytes is greater than the 1MB limit "
                + "in Kafka. Will use 1MB as the size"), eq(1500000));
    }

    @Test
    public void testCreateErrorKafkaMessage() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        String appDLQName = "app-name:dead-letter-queue";
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(appDLQName);
        Message outgoingMessageClone = outgoingMessage.clone()
                .withStack(null).withS3Details(null).withRetrialConfiguration(null).withS3MessageFile(null);
        outgoingMessageClone.getContext().getHeaders().setStack(null);
        outgoingMessageClone.getContext().getHeaders().getContext().setAuthzToken(null);
        outgoingMessageClone.setMessageReplayTimes(null);
        outgoingMessageClone.setMessageState(null);
        outgoingMessageClone.setContextVariables(null);
        outgoingMessageClone.getPartitionGroupConfiguration().setPartitionGroupName(DEFAULT_PARTITION_GROUP);
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessageClone).get();
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper ->
                        TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN(wrapper.getTopicName()).equals(appDLQName))
                .assertValue(wrapper -> wrapper.getMessageType().equals(outgoingMessage.getMessageType()))
                .assertValue(wrapper -> wrapper.getKafkaMessageJson().equals(expectedKafkaMessageJson));
    }

    @Test
    public void testCreateErrorKafkaMessageLegacy() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        String appDLQName = "app-name:dead-letter-queue";
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(appDLQName);
        Message outgoingMessageClone = outgoingMessage.clone()
                .withStack(null).withS3Details(null).withRetrialConfiguration(null).withS3MessageFile(null);
        outgoingMessageClone.getContext().getHeaders().setStack(null);
        outgoingMessageClone.getContext().getHeaders().getContext().setAuthzToken(null);
        outgoingMessageClone.setMessageReplayTimes(null);
        outgoingMessageClone.setMessageState(null);
        outgoingMessageClone.setContextVariables(null);
        outgoingMessageClone.getPartitionGroupConfiguration().setPartitionGroupName(DEFAULT_PARTITION_GROUP);
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessageClone).get();
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper ->
                        TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN(wrapper.getTopicName()).equals(appDLQName))
                .assertValue(wrapper -> wrapper.getMessageType().equals(outgoingMessage.getMessageType()))
                .assertValue(wrapper -> wrapper.getKafkaMessageJson().equals(expectedKafkaMessageJson));
    }

    @Test
    public void testErrorKafkaMessageNoAppDLQ() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(null);
        Message outgoingMessageClone = outgoingMessage.clone()
                .withStack(null).withS3Details(null).withRetrialConfiguration(null).withS3MessageFile(null);
        outgoingMessageClone.getContext().getHeaders().setStack(null);
        outgoingMessageClone.getContext().getHeaders().getContext().setAuthzToken(null);
        outgoingMessageClone.setMessageReplayTimes(null);
        outgoingMessageClone.setMessageState(null);
        outgoingMessageClone.setContextVariables(null);
        outgoingMessageClone.getPartitionGroupConfiguration().setPartitionGroupName(DEFAULT_PARTITION_GROUP);
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessageClone).get();
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper -> wrapper.getTopicName().equals(DEAD_LETTER_QUEUE))
                .assertValue(wrapper -> wrapper.getMessageType().equals(outgoingMessage.getMessageType()))
                .assertValue(wrapper -> wrapper.getKafkaMessageJson().equals(expectedKafkaMessageJson));
    }

    @Test
    public void testErrorKafkaMessageNoAppDLQLegacy() {
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(null);
        Message outgoingMessageClone = outgoingMessage.clone()
                .withStack(null).withS3Details(null).withRetrialConfiguration(null).withS3MessageFile(null);
        outgoingMessageClone.getContext().getHeaders().setStack(null);
        outgoingMessageClone.getContext().getHeaders().getContext().setAuthzToken(null);
        outgoingMessageClone.setMessageReplayTimes(null);
        outgoingMessageClone.setMessageState(null);
        outgoingMessageClone.setContextVariables(null);
        outgoingMessageClone.getPartitionGroupConfiguration().setPartitionGroupName(DEFAULT_PARTITION_GROUP);
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessageClone).get();
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper -> wrapper.getTopicName().equals(DEAD_LETTER_QUEUE))
                .assertValue(wrapper -> wrapper.getMessageType().equals(outgoingMessage.getMessageType()))
                .assertValue(wrapper -> wrapper.getKafkaMessageJson().equals(expectedKafkaMessageJson));
    }

    @Test
    public void testDLQFeatureFlagCheckContextNull() {
        assertTrue(spiedMessageAdapter.isDlqManagerSupported(null));
    }

    @Test
    public void testErrorKafkaMessageNoDLQ() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(null);
        when(mpfConfigRetriever.getConfigForAppMessageInfo(same(ENV_MANAGER_APP_NAME)))
                .thenReturn(Maybe.just(getMockAppMessageInfo().withDeadLetterQueue(null)));
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper -> StringUtils.isBlank(wrapper.getTopicName()));
    }

    @Test
    public void testErrorKafkaMessageNoEMAppMessageInfo() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(null);
        when(mpfConfigRetriever.getConfigForAppMessageInfo(same(ENV_MANAGER_APP_NAME))).thenReturn(Maybe
                .empty());
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper -> StringUtils.isBlank(wrapper.getTopicName()));
    }

    @Test
    public void testErrorKafkaMessageErrorWithEMAppMessageInfo() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(null);
        when(mpfConfigRetriever.getConfigForAppMessageInfo(same(ENV_MANAGER_APP_NAME))).thenReturn(Maybe
                .error(new MPFBadRequestException("The Message config for App: environment-manager doesn't exist.")));
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper -> StringUtils.isBlank(wrapper.getTopicName()));
    }

    @Test
    public void testValidPartitionGroup() {
        MPFKafkaConfig config = new MPFKafkaConfig();
        outgoingMessage.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withPartitionGroupName("myPg"));
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> {
                    Message message = Json.decodeValue(val.getKafkaMessageJson(), Message.class);
                    return "myPg".equals(message.getPublishedToPartitionGroup());
                });
    }

    @Test
    public void testInvalidPartitionGroup() {
        MPFKafkaConfig config = new MPFKafkaConfig();
        outgoingMessage.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withPartitionGroupName("Invalid")
                .withFailOnInvalidPartitionGroup(true));
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(IllegalArgumentException.class, "PartitionGroup Invalid is invalid for topic myTopic");
    }

    @Test
    public void testNullPartitionGroup() {
        MPFKafkaConfig config = new MPFKafkaConfig();
        String partitionKey = "partitionKey";
        outgoingMessage.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withPartitionKey(partitionKey)
                .withFailOnInvalidPartitionGroup(true));
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> {
                    Message message = Json.decodeValue(val.getKafkaMessageJson(), Message.class);
                    return DEFAULT_PARTITION_GROUP.equals(message.getPublishedToPartitionGroup())
                            && partitionKey.equals(message.getPartitionGroupConfiguration().getPartitionKey());
                })
                .assertValue(val -> partitionKey.equals(val.getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(val -> DEFAULT_PARTITION_GROUP.equals(val.getPartitionGroupConfiguration().getPartitionGroupName()));
    }

    @Test
    public void testEmptyPartitionGroup() {
        MPFKafkaConfig config = new MPFKafkaConfig();
        outgoingMessage.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName("")
                .withFailOnInvalidPartitionGroup(true));
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(IllegalArgumentException.class, "PartitionGroup  is invalid for topic myTopic");
    }

    @Test
    public void testIgnoreInvalidPartitionGroup() {
        MPFKafkaConfig config = new MPFKafkaConfig();
        outgoingMessage.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withPartitionGroupName("Invalid"));
        Counter counter = mock(Counter.class);
        Whitebox.setInternalState(spiedMessageAdapter, "invalidPartitionGroupsCounter", counter);
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .assertValue(val -> {
                    Message message = Json.decodeValue(val.getKafkaMessageJson(), Message.class);
                    return DEFAULT_PARTITION_GROUP.equals(message.getPublishedToPartitionGroup());
                });
        verify(contextLogger).warn(anyString(), anyString(), anyString(), anyString());
        verify(counter).increment();
    }

    @Test
    public void testIgnoreNullPartitionGroup() {
        MPFKafkaConfig config = new MPFKafkaConfig();
        outgoingMessage.setPartitionGroupConfiguration(new PartitionGroupConfiguration());
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> {
                    Message message = Json.decodeValue(val.getKafkaMessageJson(), Message.class);
                    return DEFAULT_PARTITION_GROUP.equals(message.getPublishedToPartitionGroup());
                });
        verify(contextLogger, never()).warn(anyString(), isNull(), anyString(), anyString());
    }

    @Test
    public void testCreateKafkaMessageTargetApplication() {
        Message outgoingMessageClone = outgoingMessage.clone();
        outgoingMessageClone.getPartitionGroupConfiguration().setPartitionGroupName(DEFAULT_PARTITION_GROUP);
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessageClone).get();
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, new MPFKafkaConfig(), APP_NAME)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(val -> expectedKafkaMessageJson.equals(val.getKafkaMessageJson()))
                .assertValue(val -> APP_NAME.equals(val.getTargetApplication()));
    }

    @Test
    public void testInitFromMessage() {
        MessageAdapterV2Impl.createAdapter(incomingMessage, pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins)
                .test()
                .awaitCount(1)
                .assertResult(spiedMessageAdapter);

        verify(mpfs3HelperImpl, never()).getAndDecodeS3File(anyString(), anyString(), any(ContextLogger.class));
        verify(mpfs3HelperImpl, never()).generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(), anyBoolean());
        assertEquals("consumerClientId", contextLogger.getBusinessContext().get(CONSUMER_CLIENT_ID_KEY));
        assertEquals("consumerBatchId", contextLogger.getBusinessContext().get(CONSUMER_BATCH_ID_KEY));
    }

    @Test
    public void testRetrievePayloadNoS3File() {
        incomingMessage.setS3MessageFile("");
        incomingMessage.setS3Details(null);
        MessageAdapterV2Impl.createAdapter(incomingMessage, pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins)
                .flatMapCompletable(MessageAdapter::retrievePayload)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfs3HelperImpl, never()).getAndDecodeS3File(anyString(), anyString(), any(ContextLogger.class));
    }

    @Test
    public void testRetrievePayloadFromS3() {
        incomingMessage.setPayload(null);
        incomingMessage.setS3Details(null);
        incomingMessage.setPublishedToPartitionGroup(null);
        incomingMessage.setConsumedFromPartition(0);
        incomingMessage.setConsumedFromTopic(null);
        String incomingVersion = "incomingS3VersionId";
        incomingMessage.setS3VersionId(incomingVersion);
        when(mpfs3HelperImpl.getMPFMessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(incomingMessage)), anyString(),
                any(ContextLogger.class)))
                .thenReturn(Single.just(com.tracelink.dnp.utils.parser.Json.encode(incomingMessage).get()));
        spiedMessageAdapter = spy((MessageAdapterV2Impl) MessageAdapterV2Impl
                .createAdapter(incomingMessage, pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins).blockingGet());
        try {
            whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(spiedMessageAdapter);
        } catch (Exception ex) {
            fail();
        }


        incomingMessage.setPublishedToPartitionGroup(PARTITION_GROUP_NAME);
        incomingMessage.setConsumedFromPartition(3);
        incomingMessage.setConsumedFromTopic(TOPIC);
        MessageAdapterV2Impl.createAdapter(incomingMessage, pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins)
                .flatMapCompletable(MessageAdapter::retrievePayload)
                .doOnComplete(() -> {
                    Message message = (Message) spiedMessageAdapter.getMessage();
                    assertEquals(PARTITION_GROUP_NAME, message.getPublishedToPartitionGroup());
                    assertEquals(TOPIC, message.getConsumedFromTopic());
                    assertEquals(3, message.getConsumedFromPartition());
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfs3HelperImpl, atLeastOnce()).getAndDecodeS3File(anyString(), eq(incomingVersion),
                any(ContextLogger.class));
        verify(mpfs3HelperImpl, never()).generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(), anyBoolean());
    }

    @Test
    public void testRetrievePayloadFromS3WithAdditionalFields() {
        Message messageWithAdditionalFields =
                com.tracelink.dnp.utils.parser.Json.decodeValueRelaxed(MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(incomingMessage), Message.class).get();
        incomingMessage.setPayload(null);
        incomingMessage.setS3Details(null);
        incomingMessage.setS3VersionId(null);
        when(mpfs3HelperImpl.getAndDecodeS3File(anyString(), isNull(),
                any(ContextLogger.class)))
                .thenReturn(Single.just(messageWithAdditionalFields));
        spiedMessageAdapter = spy((MessageAdapterV2Impl) MessageAdapterV2Impl
                .createAdapter(incomingMessage, pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins).blockingGet());
        try {
            whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(spiedMessageAdapter);
        } catch (Exception ex) {
            fail();
        }

        MessageAdapterV2Impl.createAdapter(incomingMessage, pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins)
                .flatMapCompletable(MessageAdapter::retrievePayload)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfs3HelperImpl, atLeastOnce()).getAndDecodeS3File(anyString(), isNull(), any(ContextLogger.class));
    }

    @Test
    public void testGetDefaultErrorMessageHandlerOwner() {
        assertEquals(spiedMessageAdapter.getDefaultMessageHandlerOwner(), OWNER_ID);

        List<MessageStackEntry> newMessageStack = incomingMessage.getStack();
        newMessageStack.get(newMessageStack.size() - 1).setApplicationOwnerId(OWNER_ID_2);
        MessageAdapterV2Impl.createAdapter(incomingMessage.withStack(newMessageStack), pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messageAdapter -> messageAdapter.getDefaultMessageHandlerOwner()
                        .equals(OWNER_ID_2));

        newMessageStack.get(newMessageStack.size() - 1).setApplicationOwnerId(null);
        MessageAdapterV2Impl.createAdapter(incomingMessage.withStack(newMessageStack), pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messageAdapter -> messageAdapter.getDefaultMessageHandlerOwner()
                        .equals(CONTEXTUAL_OWNER_ID));

        MessageAdapterV2Impl.createAdapter(incomingMessage.withStack(new ArrayList<>()), pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messageAdapter -> messageAdapter.getDefaultMessageHandlerOwner()
                        .equals(CONTEXTUAL_OWNER_ID));

        MessageAdapterV2Impl.createAdapter(incomingMessage.withStack(null), pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messageAdapter -> messageAdapter.getDefaultMessageHandlerOwner()
                        .equals(CONTEXTUAL_OWNER_ID));
    }

    @Test
    public void testUpdateAndReturnMessageForError() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        mockStatic(MPFErrorHandlingUtil.class);
        when(MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(any(ContextLogger.class), any(Message.class),
                any(RetryableException.class), any(MPFS3Helper.class), any(ModuleContext.class), eq(DEAD_LETTER_QUEUE)))
                .thenReturn(Single.just(message));

        spiedMessageAdapter
                .updateAndReturnMessageForError(new RetryableException(EXPECTED_ERROR_MESSAGE), new MPFKafkaConfig())
                .doOnSuccess(x -> {
                    assertEquals(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()),
                            ((Message) spiedMessageAdapter.getMessage()).getMessageType());
                    assertEquals(AUTHZ_TOKEN, ((Message) x).getContext().getHeaders().getContext().getAuthzToken());
                })
                .doOnError(err -> contextLogger.error("Error", err))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verifyStatic(MPFErrorHandlingUtil.class);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(any(ContextLogger.class), any(Message.class),
                any(RetryableException.class), any(MPFS3Helper.class), any(ModuleContext.class), eq(DEAD_LETTER_QUEUE));

        verify(spiedMessageAdapter).setErrorMessageState();
        verify(spiedMessageAdapter, never()).determineCallerProcessingId();
        verify(spiedMessageAdapter, never()).determineCallerMessageService();
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(eq(incomingMessage), eq(incomingMessage.getS3MessageKey()));
    }

    @Test
    public void testUpdateAndReturnMessageForError_uploadMessageFileSinceNotPresentInS3() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        mockStatic(MPFErrorHandlingUtil.class);
        when(MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(any(ContextLogger.class), any(Message.class),
                any(RetryableException.class), any(MPFS3Helper.class), any(ModuleContext.class), eq(DEAD_LETTER_QUEUE)))
                .thenReturn(Single.just(message));

        MessageAdapterV2Impl mockSpiedMessageAdapter = spy((MessageAdapterV2Impl) MessageAdapterV2Impl
                .createAdapter(incomingMessage.withS3VersionId(null), pipelineManager, "consumerClientId", "consumerBatchId",
                        maxMessageProcessingTimeInMins).blockingGet());

        mockSpiedMessageAdapter
                .updateAndReturnMessageForError(new RetryableException(EXPECTED_ERROR_MESSAGE), new MPFKafkaConfig())
                .doOnError(err -> contextLogger.error("Error", err))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verifyStatic(MPFErrorHandlingUtil.class);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(any(ContextLogger.class), any(Message.class),
                any(RetryableException.class), any(MPFS3Helper.class), any(ModuleContext.class), eq(DEAD_LETTER_QUEUE));

        verify(mockSpiedMessageAdapter).setErrorMessageState();
        verify(mockSpiedMessageAdapter, never()).determineCallerProcessingId();
        verify(mockSpiedMessageAdapter, never()).determineCallerMessageService();
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(eq(incomingMessage), eq(incomingMessage.getS3MessageKey()));
    }

    @Test
    public void testUpdateAndReturnMessageForErrorDefaultAuthzToken() {
        Message message = MPFBaseUtil.createMockV2Message(contextLogger);
        message.getContext().getHeaders().getContext().setAuthzToken(null);
        mockStatic(MPFErrorHandlingUtil.class);
        when(MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(any(ContextLogger.class), any(Message.class),
                any(RetryableException.class), any(MPFS3Helper.class), any(ModuleContext.class), eq(DEAD_LETTER_QUEUE)))
                .thenReturn(Single.just(message));

        spiedMessageAdapter
                .updateAndReturnMessageForError(new RetryableException(EXPECTED_ERROR_MESSAGE), new MPFKafkaConfig())
                .doOnSuccess(x -> {
                    assertEquals(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()),
                            ((Message) spiedMessageAdapter.getMessage()).getMessageType());
                    assertEquals(DEFAULT_AUTHZ_TOKEN, ((Message) x).getContext().getHeaders().getContext().getAuthzToken());
                })
                .doOnError(err -> contextLogger.error("Error", err))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verifyStatic(MPFErrorHandlingUtil.class);
        MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(any(ContextLogger.class), any(Message.class),
                any(RetryableException.class), any(MPFS3Helper.class), any(ModuleContext.class), eq(DEAD_LETTER_QUEUE));

        verify(spiedMessageAdapter).setErrorMessageState();
        verify(spiedMessageAdapter, never()).determineCallerProcessingId();
        verify(spiedMessageAdapter, never()).determineCallerMessageService();
    }

    @Test
    public void testDetermineMessageIdToUpdate() {
        incomingMessage.setMessageClass(MPFMessageClass.ACTIVITY_REQUEST);
        assertEquals(incomingMessage.getMessageProcessingId(), spiedMessageAdapter.determineMessageProcessingIdToUpdate());

        incomingMessage.setMessageClass(MPFMessageClass.ACTIVITY_RESPONSE);
        assertEquals(1, incomingMessage.getStack().size());
        assertEquals(incomingMessage.getStack().get(0).getMessageProcessingId(), spiedMessageAdapter.determineMessageProcessingIdToUpdate());
    }

    @Test
    public void testMessageStateExpiryValue() {
        when(memcachedClient.set(anyString(), anyString(), anyInt())).thenReturn(Single.just(true));
        spiedMessageAdapter.setErrorMessageState();
        spiedMessageAdapter.setMessageStateInMemcached()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(memcachedClient).set(anyString(), anyString(), eq(DEFAULT_MPF_MESSAGE_STATE_EXPIRY * 60));
    }

    @Test
    public void testErrorOnSettingMessageStateInMemcached_errorAbsorbed() {
        RuntimeException mockError = new RuntimeException("mock err msg");
        when(memcachedClient.set(anyString(), anyString(), anyInt())).thenReturn(
                Single.error(mockError));
        spiedMessageAdapter.setErrorMessageState();
        spiedMessageAdapter.setMessageStateInMemcached()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(memcachedClient).set(anyString(), anyString(), eq(DEFAULT_MPF_MESSAGE_STATE_EXPIRY * 60));
        verify(contextLogger, times(1)).error(eq(
                "Failed to update message state in Memcached with key '"
                + MESSAGE_STATE_PREFIX + incomingMessage.getMessageProcessingId() + "' and value '"
                + "ERROR" + "'"),
                eq(mockError));
    }

    @Test
    public void testErrorOnPoisonMessageState_skipMessageStateCheck_False() {
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + incomingMessage.getMessageProcessingId())))
                .thenReturn(Maybe.just(MPFMessageState.POISON.toString()));
        TestObserver<Boolean> testObserver = spiedMessageAdapter.shouldMessageBeSkipped().test();

        testObserver.assertError(MPFPoisonMessageException.class);
        testObserver.assertNotComplete();
        testObserver.assertNoValues();
    }

    @Test
    public void testErrorOnPoisonMessageState_skipMessageStateCheck_True() {
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + incomingMessage.getMessageProcessingId())))
                .thenReturn(Maybe.just(MPFMessageState.POISON.toString()));
        TestObserver<Boolean> testObserver = spiedMessageAdapter.shouldMessageBeSkipped(true).test();

        testObserver.assertError(MPFPoisonMessageException.class);
        testObserver.assertNotComplete();
        testObserver.assertNoValues();
    }

    @Test
    public void testDetermineCallerMessageService() {
        Message mockMessage = createMockDeciderMessage(contextLogger)
                .withMessageService("app-name:caller-message-service");
        CallStackUtils.pushMessageToCallStack(moduleContext, contextLogger,
                mockMessage, incomingMessage.getContext().getHeaders());
        assertEquals("app-name:caller-message-service", spiedMessageAdapter.determineCallerMessageService());
    }

    @Test
    public void testDetermineCallerMessageService_emptyCallStack() {
        incomingMessage.getContext().getHeaders().setStack(new HashMap<>());
        assertNull(spiedMessageAdapter.determineCallerMessageService());
    }

    @Test
    public void testDetermineCallerMessageService_invalidCallStackEntry() {
        Map<String, Object> callStack = incomingMessage.getContext().getHeaders().getStack();
        callStack.put(String.valueOf(callStack.size() - 1), "invalid-stack-entry");
        assertNull(spiedMessageAdapter.determineCallerMessageService());
    }

    private void assertMessageStateRequest() {
        spiedMessageAdapter.setSkipMessage(false);
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + incomingMessage.getMessageProcessingId())))
                .thenReturn(Maybe.just(MPFMessageState.COMPLETED.toString()));
        assertTrue(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + incomingMessage.getMessageProcessingId())))
                .thenReturn(Maybe.just(MPFMessageState.AWAITING_RESPONSE + ":12301394:u10"));
        assertTrue(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped(true).blockingGet());
        spiedMessageAdapter.setSkipMessage(false);
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + incomingMessage.getMessageProcessingId())))
                .thenReturn(Maybe.just(MPFMessageState.ERROR.toString()));
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + incomingMessage.getMessageProcessingId())))
                .thenReturn(Maybe.empty());
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
    }

    private void assertMessageStateResponse() {
        spiedMessageAdapter.setSkipMessage(false);
        incomingMessage.setMessageProcessingId("app-name:decider-service-PROCESS-" + DnpUtils.uuid());
        String parentId = incomingMessage.getStack().get(0).getMessageProcessingId();
        CallStackUtils.pushMessageToCallStack(moduleContext, contextLogger,
                createMockDeciderMessage(contextLogger).withMessageService("app-name:caller-message-service"),
                incomingMessage.getContext().getHeaders());
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.just(MPFMessageState.COMPLETED.toString()));
        assertTrue(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped(true).blockingGet());
        spiedMessageAdapter.setSkipMessage(false);

        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.just(MPFMessageState.AWAITING_RESPONSE + ":app-name:caller-message-service:1772649233" + incomingMessage.getMessageProcessingStartedTime()));
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);

        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.just(MPFMessageState.AWAITING_RESPONSE + ":app-name:incorrect-messageService:" + incomingMessage.getMessageProcessingStartedTime()));
        assertTrue(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);

        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.just(MPFMessageState.AWAITING_RESPONSE + ":app:caller-message-service:invalidStartedTime"));
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);

        // no messageProcessingStarted time
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.just(MPFMessageState.AWAITING_RESPONSE + ":app:caller-message-service"));
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);

        // old started time
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.just(MPFMessageState.AWAITING_RESPONSE + ":app:caller-message-service:" + (incomingMessage.getMessageProcessingStartedTime() - 1)));
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);

        // old message state syntax which contains message processing id
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.just(String.join(":", MPFMessageState.AWAITING_RESPONSE.toString(), incomingMessage.getMessageProcessingId(), String.valueOf(incomingMessage.getMessageProcessingStartedTime()))));
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);

        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.just(MPFMessageState.AWAITING_RESPONSE + ":random-invalid-value"));
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);

        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.just(MPFMessageState.ERROR.toString()));
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
        spiedMessageAdapter.setSkipMessage(false);
        when(memcachedClient.get(eq(MESSAGE_STATE_PREFIX + parentId)))
                .thenReturn(Maybe.empty());
        assertFalse(spiedMessageAdapter.shouldMessageBeSkipped().blockingGet());
    }

    /*************************
     * Util methods
     *************************/

    private String getS3IdForMessage() {
        return outgoingMessage.getS3MessageKey();
    }
}