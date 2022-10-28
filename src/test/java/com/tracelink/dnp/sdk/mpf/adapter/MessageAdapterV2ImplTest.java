/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.adapter;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderProcessorRxV2;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONTEXTUAL_OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DEAD_LETTER_QUEUE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.LICENSE_PLATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PAYLOAD_SCHEMA_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockTimerMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockAppMessageInfo;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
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
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({MPFS3Helper.class, MessageAdapterV2Impl.class, ClassLoader.class, TLAuthzTokenFactory.class,
        PrefixLookupManagerVertex.class, VaultKeyLoader.class, KafkaOutboundMessageWrapper.class, MessageUtils.class})
public class MessageAdapterV2ImplTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Helper mpfs3HelperImpl;
    private static MPFS3Client mpfs3Client;
    private static S3ClientRx s3ClientRx;

    private static Vertx vertx;

    private Message outgoingMessage;
    private Message incomingMessage;
    private static MessageAdapterV2Impl spiedMessageAdapter;
    private DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor;
    private static MPFContextReqsCarrier contextReqs;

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

        vertx = Vertx.vertx();
        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();

        TLDeciderTest handler = new TLDeciderTest();
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(new JsonObject(moduleContext.getConfigMap()))
                        .withModuleContext(moduleContext)
                        .withLicensePlate(LICENSE_PLATE)
                        .withScanRecord(createScanRecord(handler));
        outgoingMessage = createMockDeciderMessage(contextLogger);

        dnpBaseDeciderProcessor = spy(new DeciderTestProcessorV2(messageProcessorBuilder,
                PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE));
        doReturn(Single.just(List.of(outgoingMessage))).when(dnpBaseDeciderProcessor)
                .processMessage(any(MPFIntermediateMessageBase.class));

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        TLAuthzTokenClient tlAuthzTokenClient = mock(TLAuthzTokenClient.class);
        when(tlAuthzTokenClient.initialize(anyString())).thenReturn(Single.just(tlAuthzTokenClient));

        TLAuthzTokenFactory tlAuthzTokenFactory = mock(TLAuthzTokenFactory.class);
        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class)))
                .thenReturn(Single.just(tlAuthzTokenClient));

        mockStatic(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(tlAuthzTokenFactory);

        PrefixLookupManagerVertex prefixLookupManager = mock(PrefixLookupManagerVertex.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), anyBoolean())).thenReturn(
                Single.just(Pair.of("ownerId", PREFIX)));

        mpfs3HelperImpl = mock(MPFS3Helper.class);
        mpfs3Client = mock(MPFS3Client.class);
        s3ClientRx = mock(S3ClientRx.class);
        incomingMessage = createMockDeciderMessage(contextLogger);

        when(mpfs3HelperImpl.saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.just(getS3IdForMessage()));
        when(mpfs3HelperImpl.saveMPFMessageToS3(anyString(), anyString(), anyString(), anyLong(),
                anyString(), anyBoolean(), any(S3ClientRx.class))).thenReturn(Single.just(getS3IdForMessage()));
        when(mpfs3HelperImpl.getMPFMessageFromS3(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(outgoingMessage)));
        when(mpfs3HelperImpl.copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class)))
                .thenAnswer(invocation -> Single.just(Json.encode(invocation.getArgument(1))));

        whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3HelperImpl);

        contextReqs = new MPFContextReqsCarrier(mock(VaultKeyLoader.class), prefixLookupManager,
                mock(PolicyVerifier.class), ContextPoolHelper::getGraalContextPoolForHandler);

        spiedMessageAdapter = spy((MessageAdapterV2Impl) MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
                moduleContext, contextLogger, contextReqs, mpfs3Client).blockingGet());

        whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(spiedMessageAdapter);
    }

    @Test
    public void testUploadToS3Success() {
        spiedMessageAdapter.uploadMessagesToS3(List.of(outgoingMessage))
                .test()
                .awaitCount(1)
                .assertResult(Map.of(getS3IdForMessage(), outgoingMessage));

        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), any(MPFS3Client.class),
                any(ContextLogger.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class));
    }

    @Test
    public void testUploadToS3WithPresignedUrlTimerNoChange() {
        PresignedUrlTestClass payload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("alreadyUpdated");

        Message timerMessage = createMockTimerMessage(contextLogger, payload);
        when(mpfs3HelperImpl.saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.just(timerMessage.getS3MessageKey()));
        spiedMessageAdapter.uploadMessagesToS3(List.of(timerMessage))
                .test()
                .awaitCount(1)
                .assertResult(Map.of(timerMessage.getS3MessageKey(), timerMessage))
                .assertValue(value -> com.tracelink.dnp.utils.parser.Json.decodeValue(
                                ((Message) value.get(timerMessage.getS3MessageKey())).getPayload(),
                                MessageServiceManagerTimerMessagePayloadV1.class).get()
                        .getData().getPayload().contains("alreadyUpdated"));

        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), any(MPFS3Client.class),
                any(ContextLogger.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class));
        verify(mpfs3HelperImpl, never()).copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class),
                eq(PAYLOAD_SCHEMA_NAME), eq(timerMessage.getS3MessageKey()),
                eq(timerMessage.getContext().getPublishingOwnerId()), any(MPFS3Client.class));
    }

    @Test
    public void testUploadToS3WithPresignedUrlNoChange() {
        PresignedUrlTestClass payload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("alreadyUpdated");

        Message message = createMockDeciderMessage(contextLogger, payload);
        when(mpfs3HelperImpl.saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getS3MessageKey()));
        spiedMessageAdapter.uploadMessagesToS3(List.of(message))
                .test()
                .awaitCount(1)
                .assertResult(Map.of(message.getS3MessageKey(), message))
                .assertValue(value ->
                        ((Message) value.get(message.getS3MessageKey())).getPayload().contains("alreadyUpdated"));

        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), any(MPFS3Client.class),
                any(ContextLogger.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class));
        verify(mpfs3HelperImpl, never()).copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class),
                anyString(), anyString(), anyString(), any(MPFS3Client.class));
    }

    @Test
    public void testUploadToS3FromMessageClient() {
        spiedMessageAdapter.uploadMessageToS3(moduleContext, outgoingMessage, s3ClientRx, mpfs3HelperImpl)
                .test()
                .awaitCount(1)
                .assertResult(Pair.of(getS3IdForMessage(), outgoingMessage));

        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), any(MPFS3Client.class),
                any(ContextLogger.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(anyString(), anyString(), anyString(), anyLong(),
                anyString(), eq(false), any(S3ClientRx.class));
    }

    @Test
    public void testUploadToS3WithPresignedUrlFromMessageClient() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("startPresignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));

        Message message = createMockDeciderMessage(contextLogger, originalPayload);
        ArgumentCaptor<List> presignedUrlsCaptor = ArgumentCaptor.forClass(List.class);
        when(mpfs3HelperImpl.copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class), anyString(),
                eq(message.getMessageProcessingId()), anyString(), anyLong(), anyString(), any(S3ClientRx.class)))
                .thenReturn(Single.just(updatedPayload));
        when(mpfs3HelperImpl.saveMPFMessageToS3(anyString(), anyString(), anyString(), anyLong(),
                anyString(), anyBoolean(), any(S3ClientRx.class)))
                .thenReturn(Single.just(message.getS3MessageKey()));
        spiedMessageAdapter.uploadMessageToS3(moduleContext, message, s3ClientRx, mpfs3HelperImpl)
                .test()
                .awaitCount(1)
                .assertResult(Pair.of(message.getS3MessageKey(), message))
                .assertValue(value -> ((Message) value.getRight()).getPayload().equals(updatedPayload));

        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), any(MPFS3Client.class),
                any(ContextLogger.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(anyString(), anyString(), anyString(), anyLong(),
                anyString(), eq(false), any(S3ClientRx.class));
        verify(mpfs3HelperImpl, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                any(GenericTLObject.class), eq(message.getPayloadSchemaName()), eq(message.getMessageProcessingId()),
                eq(message.getContext().getPublishingOwnerId()),
                eq(message.getMessageProcessingStartedTime()),
                eq(message.getContext().getHeaders().getDataspace()), any(S3ClientRx.class));
        assertTrue(presignedUrlsCaptor.getValue()
                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PAYLOAD_SCHEMA_NAME)));
    }

    @Test
    public void testUploadToS3WithPresignedUrlTimerFromMessageClient() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("startPresignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));

        Message timerMessage = createMockTimerMessage(contextLogger, originalPayload);
        ArgumentCaptor<List> presignedUrlsCaptor = ArgumentCaptor.forClass(List.class);
        when(mpfs3HelperImpl.copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class), anyString(),
                eq(timerMessage.getMessageProcessingId()), anyString(), anyLong(), anyString(), any(S3ClientRx.class)))
                .thenReturn(Single.just(updatedPayload));
        when(mpfs3HelperImpl.saveMPFMessageToS3(anyString(), anyString(), anyString(), anyLong(),
                anyString(), anyBoolean(), any(S3ClientRx.class)))
                .thenReturn(Single.just(timerMessage.getS3MessageKey()));
        spiedMessageAdapter.uploadMessageToS3(moduleContext, timerMessage, s3ClientRx, mpfs3HelperImpl)
                .test()
                .awaitCount(1)
                .assertResult(Pair.of(timerMessage.getS3MessageKey(), timerMessage))
                .assertValue(value -> com.tracelink.dnp.utils.parser.Json.decodeValue(
                        ((Message) value.getRight()).getPayload(),
                                MessageServiceManagerTimerMessagePayloadV1.class).get()
                        .getData().getPayload().equals(updatedPayload));

        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), any(MPFS3Client.class),
                any(ContextLogger.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(anyString(), anyString(), anyString(), anyLong(),
                anyString(), eq(false), any(S3ClientRx.class));
        verify(mpfs3HelperImpl, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                any(GenericTLObject.class), eq(PAYLOAD_SCHEMA_NAME), eq(timerMessage.getMessageProcessingId()),
                eq(timerMessage.getContext().getPublishingOwnerId()),
                eq(timerMessage.getMessageProcessingStartedTime()),
                eq(timerMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class));
        assertTrue(presignedUrlsCaptor.getValue()
                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PAYLOAD_SCHEMA_NAME)));
    }

    @Test
    public void testUploadToS3ErrorMessageType() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        spiedMessageAdapter.uploadMessagesToS3(List.of(outgoingMessage))
                .test()
                .awaitCount(1)
                .assertResult(Map.of(outgoingMessage.getS3MessageKey(), outgoingMessage));

        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), anyString(), anyString(),
                anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(anyString(), anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class));
    }

    @Test
    public void testSkipMessageFromDLQ() {
        incomingMessage.setS3MessageFile("");
        assertTrue(spiedMessageAdapter.shouldMessageBeSkipped());
    }

    @Test
    public void testProcessMessage() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        spiedMessageAdapter.processMessage(outgoingMessage, dnpBaseDeciderProcessor)
                .test()
                .awaitCount(1)
                .assertResult(List.of(outgoingMessage));

        verify(dnpBaseDeciderProcessor).processMessage(any(MPFIntermediateMessageBase.class));
    }

    @Test
    public void testCreateErrorKafkaMessage() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        String appDLQName = "app-name:dead-letter-queue";
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(appDLQName);
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessage.clone()
                .withStack(null).withS3Details(null).withRetrialConfiguration(null).withS3MessageFile(null)).get();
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
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(null);
        String expectedKafkaMessageJson = com.tracelink.dnp.utils.parser.Json.encode(outgoingMessage.clone()
                .withStack(null).withS3Details(null).withRetrialConfiguration(null).withS3MessageFile(null)).get();
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper -> wrapper.getTopicName().equals(DEAD_LETTER_QUEUE))
                .assertValue(wrapper -> wrapper.getMessageType().equals(outgoingMessage.getMessageType()))
                .assertValue(wrapper -> wrapper.getKafkaMessageJson().equals(expectedKafkaMessageJson));
    }

    @Test
    public void testErrorKafkaMessageNoDLQ() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(null);
        when(mpfConfigRetriever.getConfigForAppMesssageInfo(same(ENV_MANAGER_APP_NAME), anyBoolean()))
                .thenReturn(Single.just(getMockAppMessageInfo().withDeadLetterQueue(null)));
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper -> StringUtils.isBlank(wrapper.getTopicName()));
    }

    @Test
    public void testErrorKafkaMessageNoEMAppMessageInfo() {
        incomingMessage.setMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        MPFKafkaConfig config = new MPFKafkaConfig().withDeadletterQueueTopicName(null);
        when(mpfConfigRetriever.getConfigForAppMesssageInfo(same(ENV_MANAGER_APP_NAME), anyBoolean())).thenReturn(Single
                .error(new MPFBadRequestException("The Message config for App: environment-manager doesn't exist.")));
        spiedMessageAdapter.createKafkaMessage(outgoingMessage.getS3MessageKey(), outgoingMessage, config)
                .test()
                .assertNoErrors()
                .awaitCount(1)
                .assertValue(wrapper -> StringUtils.isBlank(wrapper.getTopicName()));
    }

    @Test
    public void testErrorV1Message() {
        spiedMessageAdapter.processMessage(createMockDeciderMessageInternal(contextLogger), dnpBaseDeciderProcessor)
                .test()
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("V2 Message handler invoked with a non-V2 message."
                        + " Message handler FQN is " + "prefixapp-name:decider-service:v1:app-name:decider:v1"
                        + ", incoming message type is " + "app-name:decider:v1");
    }

    @Test
    public void testInitFromMessage() {
        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
                        moduleContext, contextLogger, contextReqs, mpfs3Client)
                .test()
                .awaitCount(1)
                .assertResult(spiedMessageAdapter);

        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), anyString(), anyString(),
                anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void testInitFromMessageNoS3File() {
        incomingMessage.setS3MessageFile("");
        incomingMessage.setS3Details(null);
        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
                        moduleContext, contextLogger, contextReqs, mpfs3Client)
                .test()
                .awaitCount(1)
                .assertResult(spiedMessageAdapter);

        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), anyString(), anyString(),
                anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void testInitFromS3() {
        incomingMessage.setPayload(null);
        incomingMessage.setS3Details(null);
        spiedMessageAdapter = spy((MessageAdapterV2Impl) MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
                moduleContext, contextLogger, contextReqs, mpfs3Client).blockingGet());
        try {
            whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(spiedMessageAdapter);
        } catch (Exception ex) {
            fail();
        }

        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
                        moduleContext, contextLogger, contextReqs, mpfs3Client)
                .test()
                .awaitCount(1)
                .assertResult(spiedMessageAdapter);

        verify(mpfs3HelperImpl, atLeastOnce()).getMPFMessageFromS3(anyString(), any(MPFS3Client.class),
                any(ContextLogger.class));
    }

    @Test
    public void testInitFromS3WithAdditionalFields() {
        incomingMessage.setPayload(null);
        incomingMessage.setS3Details(null);
        String messageStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(incomingMessage);
        when(mpfs3HelperImpl.getMPFMessageFromS3(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(messageStringWithAdditionalFields));
        spiedMessageAdapter = spy((MessageAdapterV2Impl) MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
                moduleContext, contextLogger, contextReqs, mpfs3Client).blockingGet());
        try {
            whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(spiedMessageAdapter);
        } catch (Exception ex) {
            fail();
        }

        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
                        moduleContext, contextLogger, contextReqs, mpfs3Client)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult(spiedMessageAdapter)
                .assertValue(messageAdapter -> Objects.nonNull(((Message) messageAdapter.getMessage()).getS3Details()));

        verify(mpfs3HelperImpl, atLeastOnce()).getMPFMessageFromS3(anyString(), any(MPFS3Client.class),
                any(ContextLogger.class));
    }

    @Test
    public void testGetDefaultErrorMessageHandlerOwner() {
        assertEquals(spiedMessageAdapter.getDefaultErrorMessageHandlerOwner(), OWNER_ID);

        List<MessageStackEntry> newMessageStack = incomingMessage.getStack();
        newMessageStack.get(newMessageStack.size() - 1).setApplicationOwnerId(OWNER_ID_2);
        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage.withStack(newMessageStack), moduleContext, contextLogger,
                        contextReqs, mpfs3Client)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messageAdapter -> messageAdapter.getDefaultErrorMessageHandlerOwner()
                        .equals(OWNER_ID_2));

        newMessageStack.get(newMessageStack.size() - 1).setApplicationOwnerId(null);
        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage.withStack(newMessageStack), moduleContext, contextLogger,
                        contextReqs, mpfs3Client)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messageAdapter -> messageAdapter.getDefaultErrorMessageHandlerOwner()
                        .equals(CONTEXTUAL_OWNER_ID));

        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage.withStack(new ArrayList<>()), moduleContext, contextLogger,
                        contextReqs, mpfs3Client)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messageAdapter -> messageAdapter.getDefaultErrorMessageHandlerOwner()
                        .equals(CONTEXTUAL_OWNER_ID));

        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage.withStack(null), moduleContext, contextLogger,
                        contextReqs, mpfs3Client)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messageAdapter -> messageAdapter.getDefaultErrorMessageHandlerOwner()
                        .equals(CONTEXTUAL_OWNER_ID));
    }

    /*************************
     * Util methods
     *************************/

    private String getS3IdForMessage() {
        return outgoingMessage.getS3MessageKey();
    }
}