/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageRequestDetail;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.EventClientHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.producer.Producer;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mockito;
import org.mockito.internal.matchers.apachecommons.ReflectionEquals;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_V1_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockErrorMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockMultiRegionResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNotificationMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundAppS3Message;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundPresignedS3MessageFile;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.MULTIREGION_PROCESSOR_MESSAGE_COUNT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_CLASS_MISSING;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({Utils.class, MPFS3Helper.class, ProducerRegistry.class, Producer.class, JsonSchemaManager.class,
        MessageAdapterV2Impl.class, MessageClientBase.class, KafkaOutboundMessageWrapper.class, MPFPayloadScanner.class,
        MPFKafkaProducer.class})
public class MessageClientBaseTest extends MPFTestBaseHelper {
    private MessageClientBase spiedMessageClientBase;
    private KafkaProducer<Object, String> kafkaProducer;
    private MPFS3Helper mpfs3Helper;
    private MessageAdapterV2Impl adapter;
    private EventClientRx eventClientRx;
    private ContextLogger contextLogger;
    private Message savedInnerMessage;
    private Message capturedKafkaMessage;
    private Message savedOutboundMessage;
    private static int multiRegionMessageCount = 0;
    private static final String INVALID_PRESIGNED_URL_ERROR_MESSAGE = "Failed to copy presigned url for payload";

    @Captor
    private ArgumentCaptor<Message> s3MessageCaptor = ArgumentCaptor.forClass(Message.class);
    @Captor
    private ArgumentCaptor<Message> savedMessageCaptor = ArgumentCaptor.forClass(Message.class);
    @Captor
    private ArgumentCaptor<Message> kafkaMessageCaptor = ArgumentCaptor.forClass(Message.class);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MessageClientBaseTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MessageClientBaseTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        var verticleMessenger = new VerticleMessenger();
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        init();
        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));
        eventClientRx = mock(EventClientRx.class);

        mpfs3Helper = mock(MPFS3Helper.class);
        S3ClientRx s3ClientRx = mock(S3ClientRx.class);
        MPFKafkaMessageInternal kafkaMessageInternal = createMockDeciderMPFKafkaMessageInternal(contextLogger);
        MessageInternal messageInternal = createMockDeciderMessageInternal(contextLogger);
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(kafkaMessageInternal));
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFContextReqsCarrier.class))).thenReturn(Single.just(kafkaMessageInternal));
        when(mpfs3Helper.saveMPFMessageToS3(any(Message.class), anyBoolean(), any(S3ClientRx.class)))
                .thenAnswer(invocation -> Single.just(((Message) invocation.getArgument(0)).getS3MessageKey()));
        when(mpfs3Helper.saveMPFMessageToS3Transfer(any(Message.class), anyBoolean(), any(S3ClientRx.class)))
                .thenAnswer(invocation -> Single.just(((Message) invocation.getArgument(0)).getS3MessageKey()));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(messageInternal)));
        when(mpfs3Helper.getS3Client(any(MPFContextReqsCarrier.class), any(Message.class)))
                .thenReturn(Single.just(s3ClientRx));
        when(mpfs3Helper.getS3Client(any(MPFContextReqsCarrier.class), any(HeadersInternalRequestHeaderV2.class)))
                .thenReturn(Single.just(s3ClientRx));

        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(), any(Message.class),
                any(S3ClientRx.class), any(ContextLogger.class)))
                .thenAnswer(invocation -> Single.just(Json.encode(invocation.getArgument(1))));

        mockStatic(MPFS3Helper.class);
        whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        when(MPFS3Helper.generateS3KeyForV2Message(anyString(), anyString(), anyLong(), anyString()))
                .thenCallRealMethod();

        Producer<Object, String> producer = mock(Producer.class);
        doNothing().when(producer).sendOffsetsToTransaction(any(Map.class), anyString());

        io.vertx.kafka.client.producer.KafkaProducer<Object, String> kafkaProducerDelegate = mock(io.vertx.kafka.client.producer.KafkaProducer.class);
        when(kafkaProducerDelegate.unwrap()).thenReturn(producer);

        kafkaProducer = mock(KafkaProducer.class);
        when(kafkaProducer.rxBeginTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));
        when(kafkaProducer.rxCommitTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxAbortTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.getDelegate()).thenReturn(kafkaProducerDelegate);

        ProducerRegistry producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        adapter = mock(MessageAdapterV2Impl.class);
        when(adapter.createKafkaMessage(anyString(), any(Message.class), any()))
                .thenReturn(Single.just(new KafkaOutboundMessageWrapper("topic_name", "payload_json", "message_type")));
        whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(adapter);

        mockStatic(MessageAdapterV2Impl.class);
        when(adapter.uploadMessageToS3(any(Message.class), any(S3ClientRx.class),
                any(MPFS3Helper.class), anyBoolean()))
                .thenAnswer(invocation -> {
                    Message message = invocation.getArgument(0);
                    return Single.just(Pair.of(message.getS3MessageKey(), message));
                });
        when(MessageAdapterV2Impl.createUploadMessageAdapter(any(MPFS3Helper.class), any(ModuleContext.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class))).thenReturn(Single.just(adapter));

        TransportClientRx clients = mock(TransportClientRx.class);
        EventClientRx eventClient = mock(EventClientRx.class);
        DnpContextRx context = mock(DnpContextRx.class);
        when(context.log()).thenReturn(contextLogger);

        doReturn(clients).when(context).transport();
        doReturn(eventClient).when(clients).events();

        Vertx vertx = mock(Vertx.class);
        HeadersInternalRequestHeaderV2 messageClientHeaders = createMockHeadersInternalRequestHeaderV2();
        MessageClientBase messageClientBase = new MessageClientRxImpl(contextLogger,
                messageClientHeaders,
                moduleContext,
                vertx,
                eventClient, contextReqs);
        spiedMessageClientBase = spy(messageClientBase);
        spiedMessageClientBase.initialize(context);

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        mockStatic(MPFPayloadScanner.class);
        MPFPayloadScanner mpfPayloadScanner = mock(MPFPayloadScanner.class);
        when(MPFPayloadScanner.getInstance()).thenReturn(mpfPayloadScanner);
        when(mpfPayloadScanner.getPreSignedUrlFields(any(EventClientHolder.class), anyString()))
                .thenReturn(Single.just(Collections.emptyList()));
    }

    @Test
    public void publishV1FactSuccessTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        spiedMessageClientBase.publishFactBaseUnsafe(FACT_V1_MESSAGE_TYPE, Json.encode(new HelloRequest()))
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void publishFactMessageTypeNullTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        spiedMessageClientBase.publishFactBaseUnsafe(null, Json.encode(new HelloRequest()))
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(IllegalArgumentException.class)
                .assertError(err -> "messageType or payload is empty".equals(err.getMessage()));
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void publishV1FactPayloadNullTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        spiedMessageClientBase.publishFactBaseUnsafe(FACT_V1_MESSAGE_TYPE, null)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(IllegalArgumentException.class)
                .assertError(err -> "messageType or payload is empty".equals(err.getMessage()));
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void publishV2FactSuccessTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        spiedMessageClientBase.publishFactBaseUnsafe(FACT_MESSAGE_TYPE, Json.encode(new HelloRequest()))
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfs3Helper, never()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
    }

    @Test
    public void publishV2FactSuccessWithUrlsTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        String payload = Json.encode(new HelloRequest());
        spiedMessageClientBase.publishFactBaseUnsafe(FACT_MESSAGE_TYPE, payload, mock(EventClientRx.class))
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
    }


    @Test
    public void publishV2FactPayloadNullTest() {
        spiedMessageClientBase.publishFactBaseUnsafe(FACT_MESSAGE_TYPE, null)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(IllegalArgumentException.class)
                .assertError(err -> "messageType or payload is empty".equals(err.getMessage()));
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyBoolean(), any(S3ClientRx.class));
    }

    @Test
    public void publishV2MultiRegionFactSuccessTestAppS3Message() {
        spiedMessageClientBase.publishFactAdminBase(FACT_MESSAGE_TYPE, new HelloRequest(),
                        new AdminMessageOptions().withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitCount(1)
                .assertResult();

        verifyMultiRegionMessage();
        assertSuccessfulPublishMultiRegionFactBase(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertEquals(FACT_MESSAGE_TYPE,
                decodeOutboundAppS3Message(savedOutboundMessage.getPayload()).getMessageType());
        assertSuccessfulPublishMultiRegionEncodedMessage(savedInnerMessage, savedOutboundMessage);
    }

    @Test
    public void publishV2MultiRegionUnsafeFactSuccessTestPresignedS3MessageFile() {
        spiedMessageClientBase.publishFactAdminBase(FACT_MESSAGE_TYPE,
                        new HelloRequest("a".repeat(MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)),
                        new AdminMessageOptions().withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitCount(1)
                .assertResult();

        verifyMultiRegionMessage();
        assertSuccessfulPublishMultiRegionFactBase(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertSuccessfulPublishMultiRegionMessageFile(savedInnerMessage, savedOutboundMessage);
    }

    @Test
    public void timerPublishRequestTest() {
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(DECIDER_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder(null,
                ACTIVITY_MESSAGE_TYPE,
                ACTIVITY_MESSAGE_SERVICE,
                new HelloRequest(),
                "authz",
                "lp",
                "lc",
                "procNetworkId",
                "contextualOwner",
                "ownerId",
                stackJson,
                "headerStack",
                100,
                0,
                1000L,
                null)
                .withDestinationRegion(CURRENT_TL_REGION);

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message capturedMessage = s3MessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
    }

    @Test
    public void timerPublishRequestMultiRegionTest() {
        MessageStackEntry messageStackEntry = new MessageStackEntry()
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageProcessingId("parent_id")
                .withMessageProcessingStartedTime(Instant.now().toEpochMilli())
                .withOwnerId("owner");
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder(null,
                ACTIVITY_MESSAGE_TYPE,
                ACTIVITY_MESSAGE_SERVICE,
                new HelloRequest(),
                "authz",
                "lp",
                "lc",
                "procNetworkId",
                "contextualOwner",
                "ownerId",
                stackJson,
                "headerStack",
                100,
                0,
                1000L,
                null)
                .withDestinationRegion(OTHER_REGION);

        Message parent = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(S3ClientRx.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(parent));

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message capturedMessage = s3MessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        incrementMultiRegionMessageCountAndValidateMetric();
    }

    @Test
    public void timerPublishRequestFactInStackTest() {
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(FACT_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder(null,
                ACTIVITY_MESSAGE_TYPE,
                ACTIVITY_MESSAGE_SERVICE,
                new HelloRequest(),
                "authz",
                "lp",
                "lc",
                "procNetworkId",
                "contextualOwner",
                "ownerId",
                stackJson,
                "headerStack",
                100,
                0,
                1000L,
                null)
                .withDestinationRegion(CURRENT_TL_REGION);

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertTrue(capturedMessage.getStack().isEmpty());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertTrue(capturedMessage.getStack().isEmpty());
    }

    @Test
    public void timerPublishRequestEmptyStackTest() {
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(FACT_MESSAGE_TYPE);
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder(null,
                ACTIVITY_MESSAGE_TYPE,
                ACTIVITY_MESSAGE_SERVICE,
                new HelloRequest(),
                "authz",
                "lp",
                "lc",
                "procNetworkId",
                "contextualOwner",
                "ownerId",
                "[]",
                "headerStack",
                100,
                0,
                1000L,
                null)
                .withDestinationRegion(CURRENT_TL_REGION);

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertTrue(capturedMessage.getStack().isEmpty());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertTrue(capturedMessage.getStack().isEmpty());
    }

    /**
     * Verifying that multi-region message was called in saveMPFMessageToS3, uploadMessageToS3, and createKafkaMessage methods
     * Verify that pre-signed urls are copied for the multi-region message
     * And capturing messages needed for assertions in other assertion methods
     */
    private void verifyMultiRegionMessage() {
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(savedMessageCaptor.capture(),
                eq(false), any(S3ClientRx.class));
        savedInnerMessage = savedMessageCaptor.getValue();

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                nullable(MPFKafkaConfig.class));
        capturedKafkaMessage = kafkaMessageCaptor.getValue();

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        savedOutboundMessage = s3MessageCaptor.getValue();

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(S3ClientRx.class),
                any(ContextLogger.class));
        incrementMultiRegionMessageCountAndValidateMetric();
    }

    /**
     * For multi-region fact scenarios assert that the outbound message is correct, the inner message gets saved
     * to s3, and the outbound message is what is published to kafka and saved from the adapter.
     *
     * @param savedInnerMessage    Captured multi-region message that gets saved to the static bucket
     * @param capturedKafkaMessage Captured outbound message that gets published to kafka
     * @param savedOutboundMessage Captured outbound message that gets saved to s3 by the adapter
     */
    public static void assertSuccessfulPublishMultiRegionFactBase(Message savedInnerMessage,
                                                                  Message capturedKafkaMessage,
                                                                  Message savedOutboundMessage) {
        assertEquals(FACT_MESSAGE_TYPE, savedInnerMessage.getMessageType());
        assertEquals(OTHER_REGION, savedInnerMessage.getDestinationTLRegion());

        assertEquals(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE, capturedKafkaMessage.getMessageType());

        assertEquals(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE, savedOutboundMessage.getMessageType());
        assertEquals(OTHER_REGION,
                decodeOutboundPayload(savedOutboundMessage.getPayload()).getData().getDestinationTLRegion());
        assertEquals(savedOutboundMessage.getMessageProcessingId(), capturedKafkaMessage.getMessageProcessingId());
    }

    /**
     * Asserting that published message is outbound message and has only AppS3Message field.
     *
     * @param savedInnerMessage    Captured multi-region message that gets saved to the static bucket
     * @param savedOutboundMessage Captured outbound message that gets saved to s3 by the adapter
     */
    public static void assertSuccessfulPublishMultiRegionEncodedMessage(Message savedInnerMessage,
                                                                        Message savedOutboundMessage) {
        assertNull(decodeOutboundPayload(savedOutboundMessage.getPayload()).getData().getPresignedS3MessageFile());
        assertNotNull(decodeOutboundPayload(savedOutboundMessage.getPayload()).getData().getAppS3Message());
        assertEquals(savedInnerMessage.getMessageProcessingId(),
                decodeOutboundAppS3Message(savedOutboundMessage.getPayload()).getMessageProcessingId());
    }

    /**
     * Asserting that published message has presignedS3MessageFile field.
     *
     * @param savedInnerMessage    Captured multi-region message that gets saved to the static bucket
     * @param savedOutboundMessage Captured outbound message that gets saved to s3 by the adapter
     */
    public static void assertSuccessfulPublishMultiRegionMessageFile(Message savedInnerMessage,
                                                               Message savedOutboundMessage) {
        assertNotNull(decodeOutboundPayload(savedOutboundMessage.getPayload()).getData().getPresignedS3MessageFile());
        assertNull(decodeOutboundPayload(savedOutboundMessage.getPayload()).getData().getAppS3Message());
        assertEquals(savedInnerMessage.getS3MessageKey(),
                decodeOutboundPresignedS3MessageFile(savedOutboundMessage.getPayload()));
    }

    @Test
    public void publishV2MultiRegionFactPayloadNullTest() {
        spiedMessageClientBase.publishFactAdminBase(FACT_MESSAGE_TYPE, null, new AdminMessageOptions()
                        .withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(IllegalArgumentException.class, "messageType or payload is empty");
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyBoolean(), any(S3ClientRx.class));
    }

    @Test
    public void publishV2MultiRegionFactInvalidMessageTypeTest() {
        spiedMessageClientBase.publishFactAdminBase(FACT_V1_MESSAGE_TYPE, new HelloRequest(), new AdminMessageOptions()
                        .withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(IllegalArgumentException.class,
                        String.format(MESSAGE_CLASS_MISSING, FACT_V1_MESSAGE_TYPE));
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyBoolean(), any(S3ClientRx.class));
    }

    @Test
    public void publishV2AdminFactSameRegionSuccessTest() {
        spiedMessageClientBase.publishFactAdminBase(FACT_MESSAGE_TYPE, new HelloRequest(), new AdminMessageOptions(),
                        eventClientRx)
                .test()
                .awaitCount(1)
                .assertResult();

        ArgumentCaptor<Message> kafkaMessageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                nullable(MPFKafkaConfig.class));
        Message capturedKafkaMessage = kafkaMessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, capturedKafkaMessage.getMessageType());

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message savedOutboundFactMessage = s3MessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, savedOutboundFactMessage.getMessageType());

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class),  any(S3ClientRx.class),
                any(ContextLogger.class));
    }

    @Test
    public void publishV2AdminFactUnsafeSameRegionSuccessTest() {
        spiedMessageClientBase.publishFactAdminBase(FACT_MESSAGE_TYPE, new HelloRequest(), new AdminMessageOptions(),
                        eventClientRx)
                .test()
                .awaitCount(1)
                .assertResult();

        ArgumentCaptor<Message> kafkaMessageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                nullable(MPFKafkaConfig.class));
        Message capturedKafkaMessage = kafkaMessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, capturedKafkaMessage.getMessageType());

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message savedOutboundFactMessage = s3MessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, savedOutboundFactMessage.getMessageType());

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class),  any(S3ClientRx.class),
                any(ContextLogger.class));
    }

    @Test
    public void publishV2AdminFactNullMessageOptionsTest() {
        spiedMessageClientBase.publishFactAdminBase(FACT_MESSAGE_TYPE, new HelloRequest(), null, eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(IllegalArgumentException.class, "messageOptions cannot be null");
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyBoolean(), any(S3ClientRx.class));
    }

    @Test
    public void sendMultiRegionRequestSuccessTest() {
        spiedMessageClientBase.sendRequestAdminBase(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, new HelloRequest(),
                        new AdminMessageOptions().withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitCount(1)
                .assertResult();
        verifyMultiRegionMessage();
        assertSuccessfulSendMultiRegionRequest(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
    }

    @Test
    public void sendMultiRegionRequestUnsafeSuccessTestAppS3Message() {
        spiedMessageClientBase.sendRequestAdminBase(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, new HelloRequest(),
                        new AdminMessageOptions().withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitCount(1)
                .assertResult();
        verifyMultiRegionMessage();
        assertSuccessfulSendMultiRegionRequest(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertEquals(DECIDER_MESSAGE_TYPE,
                decodeOutboundAppS3Message(savedOutboundMessage.getPayload()).getMessageType());
        assertSuccessfulPublishMultiRegionEncodedMessage(savedInnerMessage, savedOutboundMessage);
    }

    @Test
    public void sendMultiRegionRequestUnsafeSuccessTestPresignedS3MessageFile() {
        spiedMessageClientBase.sendRequestAdminBase(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE,
                        new HelloRequest("a".repeat(MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)),
                        new AdminMessageOptions().withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitCount(1)
                .assertResult();
        verifyMultiRegionMessage();
        assertSuccessfulSendMultiRegionRequest(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertSuccessfulPublishMultiRegionMessageFile(savedInnerMessage, savedOutboundMessage);
    }

    /**
     * For multi-region request scenarios assert that the outbound message is correct, the inner message gets saved
     * to s3, and the outbound message is what is published to kafka and saved from the adapter.
     *
     * @param savedInnerMessage    Captured multi-region message that gets saved to the static bucket
     * @param capturedKafkaMessage Captured outbound message that gets published to kafka
     * @param savedOutboundMessage Captured outbound message that gets saved to s3 by the adapter
     */
    public static void assertSuccessfulSendMultiRegionRequest(Message savedInnerMessage,
                                                              Message capturedKafkaMessage,
                                                              Message savedOutboundMessage) {
        assertEquals(DECIDER_MESSAGE_TYPE, savedInnerMessage.getMessageType());
        assertEquals(DECIDER_MESSAGE_SERVICE, savedInnerMessage.getMessageService());
        assertEquals(OTHER_REGION, savedInnerMessage.getDestinationTLRegion());

        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, capturedKafkaMessage.getMessageType());
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE, capturedKafkaMessage.getMessageService());

        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, savedOutboundMessage.getMessageType());
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE, savedOutboundMessage.getMessageService());
        assertEquals(OTHER_REGION,
                decodeOutboundPayload(savedOutboundMessage.getPayload()).getData().getDestinationTLRegion());

        assertEquals(savedOutboundMessage.getMessageProcessingId(), capturedKafkaMessage.getMessageProcessingId());
    }

    @Test
    public void sendMultiRegionRequestPayloadNullTest() {
        spiedMessageClientBase.sendRequestAdminBase(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, null,
                        new AdminMessageOptions().withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailureAndMessage(IllegalArgumentException.class, "payload on outgoing request is empty");
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyBoolean(), any(S3ClientRx.class));
    }

    @Test
    public void sendAdminRequestSameRegionSuccessTest() {
        spiedMessageClientBase.sendRequestAdminBase(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, new HelloRequest(),
                        new AdminMessageOptions(), eventClientRx)
                .doOnComplete(() -> System.out.println("send request succeeded."))
                .doOnError(e -> System.out.println("send request error encountered: " + e))
                .test()
                .awaitCount(1)
                .assertResult();

        ArgumentCaptor<Message> kafkaMessageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                nullable(MPFKafkaConfig.class));
        Message capturedKafkaMessage = kafkaMessageCaptor.getValue();
        assertEquals(DECIDER_MESSAGE_TYPE, capturedKafkaMessage.getMessageType());
        assertEquals(DECIDER_MESSAGE_SERVICE, capturedKafkaMessage.getMessageService());

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message savedOutboundRequestMessage = s3MessageCaptor.getValue();
        assertEquals(DECIDER_MESSAGE_TYPE, savedOutboundRequestMessage.getMessageType());
        assertEquals(DECIDER_MESSAGE_SERVICE, savedOutboundRequestMessage.getMessageService());
        assertEquals(savedOutboundRequestMessage.getMessageProcessingId(), capturedKafkaMessage.getMessageProcessingId());

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(S3ClientRx.class),
                any(ContextLogger.class));
    }

    @Test
    public void sendAdminRequestNullMessageOptionsTest() {
        spiedMessageClientBase.sendRequestAdminBase(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, new HelloRequest(),
                        null, eventClientRx)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailureAndMessage(IllegalArgumentException.class, "messageOptions cannot be null");
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyBoolean(), any(S3ClientRx.class));
    }

    @Test
    public void sendDeciderRequestMessageSuccessTest() {
        assertSuccessfulSendMessageUnsafe(MPFBaseUtil.createMockDeciderMessage(contextLogger));
    }
    @Test
    public void sendDeciderResponseMessageSuccessTest() {
        assertSuccessfulSendMessageUnsafe(createMockDeciderResponseMessage(contextLogger));
    }
    @Test
    public void sendMultiRegionDeciderResponseMessageSuccessTest() {
        // sendMessageUnsafe() treats all messages like single region.
        assertSuccessfulSendMessageUnsafe(createMockDeciderResponseMessage(contextLogger)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withOriginatingTLRegion(OTHER_REGION));
    }
    @Test
    public void sendActivityRequestMessageSuccessTest() {
        assertSuccessfulSendMessageUnsafe(MPFBaseUtil.createMockActivityMessage(contextLogger));
    }
    @Test
    public void sendActivityResponseMessageSuccessTest() {
        assertSuccessfulSendMessageUnsafe(createMockActivityResponseMessage(contextLogger, "id"));
    }
    @Test
    public void sendNotificationMessageSuccessTest() {
        assertSuccessfulSendMessageUnsafe(createMockNotificationMessage(contextLogger));
    }

    @Test
    public void sendMultiRegionNotificationMessageSuccessTest() {
        // sendMessageUnsafe() treats all messages like single region.
        assertSuccessfulSendMessageUnsafe(createMockNotificationMessage(contextLogger)
                .withDestinationTLRegion(OTHER_REGION)
                .withOriginatingTLRegion(CURRENT_TL_REGION));
    }

    @Test
    public void sendErrorResponseMessageSuccessTest() {
        assertSuccessfulSendMessageUnsafe(MPFBaseUtil.createMockErrorMessage(contextLogger));
    }

    /**
     * Assert that the given message can be sent successfully using the sendMessageUnsafe endpoint.
     *
     * @param message Message to test sending.
     */
    private void assertSuccessfulSendMessageUnsafe(Message message) {
        spiedMessageClientBase.sendMessageUnsafe(message)
                .doOnComplete(() -> System.out.println("send message succeeded."))
                .doOnError(e -> System.out.println("send message error encountered: " + e))
                .test()
                .awaitCount(1)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(true));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfs3Helper, never()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
        assertEquals(message, outgoingMessage);
    }

    @Test
    public void sendDeciderRequestMessageSuccessTest_withEventClient() {
        assertSuccessfulSendMessageUnsafe(MPFBaseUtil.createMockDeciderMessage(contextLogger), eventClientRx);
    }
    @Test
    public void sendDeciderResponseMessageSuccessTest_withEventClient() {
        assertSuccessfulSendMessageUnsafe(createMockDeciderResponseMessage(contextLogger), eventClientRx);
    }
    @Test
    public void sendActivityRequestMessageSuccessTest_withEventClient() {
        assertSuccessfulSendMessageUnsafe(MPFBaseUtil.createMockActivityMessage(contextLogger), eventClientRx);
    }
    @Test
    public void sendActivityResponseMessageSuccessTest_withEventClient() {
        assertSuccessfulSendMessageUnsafe(createMockActivityResponseMessage(contextLogger, "id"), eventClientRx);
    }
    @Test
    public void sendNotificationMessageSuccessTest_withEventClient() {
        assertSuccessfulSendMessageUnsafe(createMockNotificationMessage(contextLogger), eventClientRx);
    }
    @Test
    public void sendErrorResponseMessageSuccessTest_withEventClient() {
        assertSuccessfulSendMessageUnsafe(MPFBaseUtil.createMockErrorMessage(contextLogger), eventClientRx);
    }

    /**
     * Assert that s message can be sent successfully using the sendMessageUnsafe endpoint with large payload support.
     *
     * @param message       Message to test sending.
     * @param eventClientRx Event client mock for large payload support
     */
    private void assertSuccessfulSendMessageUnsafe(Message message, EventClientRx eventClientRx) {
        spiedMessageClientBase.sendMessageUnsafe(message, eventClientRx)
                .doOnComplete(() -> System.out.println("send message succeeded."))
                .doOnError(e -> System.out.println("send message error encountered: " + e))
                .test()
                .awaitCount(1)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(true));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
        assertEquals(message, outgoingMessage);
    }

    @Test
    public void sendMessage_errorResponseWithPresignedUrls() {
        String newPresignedUrlValue = "presignedUrl";
        PresignedUrlTestClass presignedUrlPayload =
                MPFBaseUtil.createMockTlObjectWithPresignedUrls(newPresignedUrlValue);
        String encodedPresignedUrlPayload = Json.encode(presignedUrlPayload);
        String mpfS3Payload = com.tracelink.dnp.utils.parser.Json
                .encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();
        PowerMockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), any(MPFS3Client.class))).thenReturn(Single.just(encodedPresignedUrlPayload));
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(),
                        anyMap(), anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(mpfS3Payload));
        int numNestedErrorPayloads = 3;
        Message message = createMockErrorMessage(contextLogger);
        message.setPayload(MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads,
                encodedPresignedUrlPayload, DECIDER_MESSAGE_TYPE_PRESIGNED_URL));
        spiedMessageClientBase.sendMessageUnsafe(message, eventClientRx)
                .test()
                .awaitCount(1)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(true));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
        assertEquals(mpfS3Payload,
                MPFBaseUtil.getNestedInitiatingPayload(numNestedErrorPayloads, outgoingMessage.getPayload()));
    }

    @Test
    public void sendMessageFailureTest_missingFields() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        Message messageClone = message.clone();
        spiedMessageClientBase.sendMessageUnsafe(message.clone().withMessageClass((MPFMessageClass) null))
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "Message class cannot be null");
        spiedMessageClientBase.sendMessageUnsafe(message.clone().withMessageProcessingId(""))
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "messageProcessingId is blank");
        messageClone.getStack().get(0).setMessageProcessingId("");
        spiedMessageClientBase.sendMessageUnsafe(messageClone)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "messageProcessingId, messageType, or "
                        + "messageService is missing from a stack entry");
        spiedMessageClientBase.sendMessageUnsafe(message.clone().withPayload(null))
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "messageType, payloadSchemaName, or payload is empty");
        spiedMessageClientBase.sendMessageUnsafe(message.clone().withRetrialConfiguration(null))
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, "retrialConfiguration must be present with"
                        + " positive values for request and error response messages");
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
    }

    @Test
    public void sendMessageFailureTest_invalidPresignedUrl() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        spiedMessageClientBase.sendMessageUnsafe(message, eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, INVALID_PRESIGNED_URL_ERROR_MESSAGE);
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
    }

    @Test
    public void sendMessageFailureTest_invalidActivityMessageService() {
        Message message = MPFBaseUtil.createMockActivityMessage(contextLogger)
                .withMessageService(DECIDER_MESSAGE_SERVICE);
        spiedMessageClientBase.sendMessageUnsafe(message)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, String.format("Message service %s to"
                                + " send message is not valid, should be activity message service for activity "
                                + "request message type %s", DECIDER_MESSAGE_SERVICE, message.getMessageType()));
        spiedMessageClientBase.sendMessageUnsafe(message, eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, String.format("Message service %s to"
                        + " send message is not valid, should be activity message service for activity "
                        + "request message type %s", DECIDER_MESSAGE_SERVICE, message.getMessageType()));
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
    }

    @Test
    public void sendMessageFailureTest_invalidDeciderMessageService() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger)
                .withMessageService(ACTIVITY_MESSAGE_SERVICE);
        spiedMessageClientBase.sendMessageUnsafe(message)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, String.format("Message service %s to "
                        + "send message is not valid, should be decider message service for %s message type"
                        + " %s", ACTIVITY_MESSAGE_SERVICE, message.getMessageClass(), message.getMessageType()));
        spiedMessageClientBase.sendMessageUnsafe(message, eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, String.format("Message service %s to "
                        + "send message is not valid, should be decider message service for %s message type"
                        + " %s", ACTIVITY_MESSAGE_SERVICE, message.getMessageClass(), message.getMessageType()));
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
    }

    /**
     * When replaying a fact, we just resend the original fact "as is".
     */
    @Test
    public void testReplayFact() {
        // Create the message we are replaying.
        Message notificationMessage = createMockNotificationMessage(contextLogger);
        String s3Key = notificationMessage.getS3MessageKey();

        // Mock the actual sending logic on the spy.  We just want to verify the argument passed to it.
        doReturn(Completable.complete()).when(spiedMessageClientBase).sendKafkaMessage(any(Message.class),
                anyBoolean(), anyBoolean(), anyBoolean(), any(EventClientHolder.class));

        // Mock the downloading from S3 logic.
        when(mpfs3Helper.getAndDecodeS3File(eq(s3Key), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(notificationMessage));

        // Call the method we are validating.
        spiedMessageClientBase.sendUpdatedMessageForReplay(s3Key)
                .test()
                .awaitCount(1)
                .assertResult();


        // Capture the message passed to the (mocked) sending method.
        verify(spiedMessageClientBase).sendKafkaMessage(s3MessageCaptor.capture(), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));
        Message replayedMessage = s3MessageCaptor.getValue();

        // Verify that the original message was basically replayed "as is".
        assertEquals(Json.encode(notificationMessage), Json.encode(replayedMessage)); // quick and dirty deep equals
    }

    /**
     * When replaying a request, we just resend the original request "as is".
     * The child list of the caller should be updated.
     */
    @Test
    public void testReplayRequest() {
        Message deciderMessage = createMockDeciderMessage(contextLogger);
        Message message = createMockActivityMessage(contextLogger);
        String s3Key = message.getS3MessageKey();

        // verify that the request child list is empty to begin with
        assertEquals(0, deciderMessage.getS3Details().getChildList().size());

        // Mock the actual sending logic on the spy.  We just want to verify the argument passed to it.
        doReturn(Completable.complete()).when(spiedMessageClientBase).sendKafkaMessage(any(Message.class),
                anyBoolean(), anyBoolean(), anyBoolean(), any(EventClientHolder.class));

        // Mock the downloading from S3 logic.
        when(mpfs3Helper.getAndDecodeS3File(eq(s3Key), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(message));

        // Simulate getting the decider message as parent
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(deciderMessage));

        // Call the method we are validating.
        spiedMessageClientBase.sendUpdatedMessageForReplay(s3Key)
                .test()
                .awaitCount(1)
                .assertResult();

        // Capture the message passed to the (mocked) sending method.
        verify(spiedMessageClientBase).sendKafkaMessage(s3MessageCaptor.capture(), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));
        Message replayedMessage = s3MessageCaptor.getValue();

        // Assert message is simply replayed.
        assertEquals(Json.encode(message), Json.encode(replayedMessage)); // quick and dirty deep equals

        // verify that the request child list is updated
        assertEquals(1, deciderMessage.getS3Details().getChildList().size());
    }

    /**
     * When replaying a response, we actually replay the original request.
     * Verify that the request was properly reconstituted from the S3 details of the response.
     * The child list of the caller should be updated.
     */
    @Test
    public void testReplayResponse() {
        // Create the message we are replaying.
        Message requestMessage = createMockDeciderMessage(contextLogger);
        Message responseMessage = createMockDeciderResponseMessage(contextLogger, requestMessage);

        // verify that the request child list is empty to begin with
        assertEquals(0, requestMessage.getS3Details().getChildList().size());

        // Mock the actual sending logic on the spy.  We just want to verify the argument passed to it.
        doReturn(Completable.complete()).when(spiedMessageClientBase).sendKafkaMessage(any(Message.class),
                anyBoolean(), anyBoolean(), anyBoolean(), any(EventClientHolder.class));

        // Mock the downloading from S3 logic.
        when(mpfs3Helper.getAndDecodeS3File(eq(responseMessage.getS3MessageKey()), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(responseMessage));
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(requestMessage));

        // Call the method we are validating.
        spiedMessageClientBase.sendUpdatedMessageForReplay(responseMessage.getS3MessageKey())
                .test()
                .awaitCount(1)
                .assertResult();

        // Capture the message passed to the (mocked) sending method.
        verify(spiedMessageClientBase).sendKafkaMessage(s3MessageCaptor.capture(), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));
        Message replayedMessage = s3MessageCaptor.getValue();

        // Verify that the message we are replaying was properly "massaged" prior to replay.
        // In this case, we need to replay the original request, not the response.
        MessageRequestDetail requestDetails = responseMessage.getS3Details().getRequestDetails();
        assertEquals(requestDetails.getRequestMessageType(), replayedMessage.getMessageType());
        assertEquals(requestDetails.getRequestMessageService(), replayedMessage.getMessageService());
        assertEquals(requestDetails.getRequestPayloadSchemaName(), replayedMessage.getPayloadSchemaName());
        assertEquals(requestDetails.getRequestPayload(), replayedMessage.getPayload());
        assertEquals(requestDetails.getRequestMessageClass(), replayedMessage.getMessageClass());
        assertEquals(requestDetails.getRequestPartitionGroupConfiguration(), replayedMessage.getPartitionGroupConfiguration());
        assertTrue(new ReflectionEquals(requestDetails.getRequestRetrialConfiguration()).matches(replayedMessage.getRetrialConfiguration())); // missing a proper equals method
        assertTrue(new ReflectionEquals(requestDetails.getRequestMessageContext()).matches(replayedMessage.getContext())); // missing a proper equals method
        assertNull(replayedMessage.getS3Details().getRequestDetails());
        assertEquals(responseMessage.getOriginatingTLRegion(), replayedMessage.getDestinationTLRegion());

        // verify that the request child list is updated
        assertEquals(1, requestMessage.getS3Details().getChildList().size());
    }

    /**
     * When replaying a response, we actually replay the original request.
     * Verify that the request was properly reconstituted from the S3 details of the response.
     * Verify that if S3 details was missing a retrial configuration, a default is used.
     * The child list of the caller should be updated.
     */
    @Test
    public void testReplayResponse_NullRetrialConfiguration() {
        // Create the message we are replaying.
        Message requestMessage = createMockDeciderMessage(contextLogger);
        Message responseMessage = createMockDeciderResponseMessage(contextLogger, requestMessage);

        // Nullify the request details retrial configuration.  Should cause default to be used
        MessageRetrialConfiguration defaultRetrialConfig = MessageUtils.createRetrialConfigurationIfNeeded(null);
        responseMessage.getS3Details().getRequestDetails().withRequestRetrialConfiguration(null);

        // verify that the request child list is empty to begin with
        assertEquals(0, requestMessage.getS3Details().getChildList().size());

        // Mock the actual sending logic on the spy.  We just want to verify the argument passed to it.
        doReturn(Completable.complete()).when(spiedMessageClientBase).sendKafkaMessage(any(Message.class),
                anyBoolean(), anyBoolean(), anyBoolean(), any(EventClientHolder.class));

        // Mock the downloading from S3 logic.
        when(mpfs3Helper.getAndDecodeS3File(eq(responseMessage.getS3MessageKey()), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(responseMessage));
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(requestMessage));

        // Call the method we are validating.
        spiedMessageClientBase.sendUpdatedMessageForReplay(responseMessage.getS3MessageKey())
                .test()
                .awaitCount(1)
                .assertResult();

        // Capture the message passed to the (mocked) sending method.
        verify(spiedMessageClientBase).sendKafkaMessage(s3MessageCaptor.capture(), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));
        Message replayedMessage = s3MessageCaptor.getValue();

        // Verify that the message we are replaying was properly "massaged" prior to replay.
        // In this case, we need to replay the original request, not the response.
        MessageRequestDetail requestDetails = responseMessage.getS3Details().getRequestDetails();
        assertEquals(requestDetails.getRequestMessageType(), replayedMessage.getMessageType());
        assertEquals(requestDetails.getRequestMessageService(), replayedMessage.getMessageService());
        assertEquals(requestDetails.getRequestPayloadSchemaName(), replayedMessage.getPayloadSchemaName());
        assertEquals(requestDetails.getRequestPayload(), replayedMessage.getPayload());
        assertEquals(requestDetails.getRequestMessageClass(), replayedMessage.getMessageClass());
        assertEquals(requestDetails.getRequestPartitionGroupConfiguration(), replayedMessage.getPartitionGroupConfiguration());
        assertTrue(new ReflectionEquals(defaultRetrialConfig).matches(replayedMessage.getRetrialConfiguration())); // missing a proper equals method
        assertTrue(new ReflectionEquals(requestDetails.getRequestMessageContext()).matches(replayedMessage.getContext())); // missing a proper equals method
        assertNull(replayedMessage.getS3Details().getRequestDetails());
        assertEquals(responseMessage.getOriginatingTLRegion(), replayedMessage.getDestinationTLRegion());

        // verify that the request child list is updated
        assertEquals(1, requestMessage.getS3Details().getChildList().size());
    }


    /**
     * When replaying an MR fact from the originating region, it needs to forward to the destination region but
     * otherwise the payload is sent "as is".
     */
    @Test
    public void testReplayMultiRegionFactFromOriginatingRegion() {
        Message message = createMockNotificationMessage(contextLogger)
                .withDestinationTLRegion(OTHER_REGION)
                .withOriginatingTLRegion(CURRENT_TL_REGION);
        String s3Key = message.getS3MessageKey();

        // Mock the actual sending logic on the spy.  We just want to verify the argument passed to it.
        doReturn(Completable.complete()).when(spiedMessageClientBase).sendKafkaMessage(any(Message.class),
                anyBoolean(), anyBoolean(), anyBoolean(), any(EventClientHolder.class));

        // Mock the downloading from S3 logic.
        when(mpfs3Helper.getAndDecodeS3File(eq(s3Key), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(message));

        // Call the method we are validating.
        spiedMessageClientBase.sendUpdatedMessageForReplay(s3Key)
                .test()
                .awaitCount(1)
                .assertResult();

        // Capture the message passed to the (mocked) sending method.
        verify(spiedMessageClientBase).sendKafkaMessage(s3MessageCaptor.capture(), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));
        Message replayedMessage = s3MessageCaptor.getValue();
        replayedMessage = decodeOutboundAppS3Message(replayedMessage.getPayload());
        assertEquals(Json.encode(message), Json.encode(replayedMessage)); // quick and dirty deep equals

        incrementMultiRegionMessageCountAndValidateMetric();
    }

    /**
     * When replaying an MR fact from the destination region, it can send it directly "as is".
     */
    @Test
    public void testReplayMultiRegionFactFromDestinationRegion() {
        Message message = createMockNotificationMessage(contextLogger)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withOriginatingTLRegion(OTHER_REGION);
        String s3Key = message.getS3MessageKey();

        // Mock the actual sending logic on the spy.  We just want to verify the argument passed to it.
        doReturn(Completable.complete()).when(spiedMessageClientBase).sendKafkaMessage(any(Message.class),
                anyBoolean(), anyBoolean(), anyBoolean(), any(EventClientHolder.class));

        // Mock the downloading from S3 logic.
        when(mpfs3Helper.getAndDecodeS3File(eq(s3Key), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(message));

        // Call the method we are validating.
        spiedMessageClientBase.sendUpdatedMessageForReplay(s3Key)
                .test()
                .awaitCount(1)
                .assertResult();

        // Capture the message passed to the (mocked) sending method.
        verify(spiedMessageClientBase).sendKafkaMessage(s3MessageCaptor.capture(), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));
        Message replayedMessage = s3MessageCaptor.getValue();
        assertEquals(Json.encode(message), Json.encode(replayedMessage)); // quick and dirty deep equals
    }

    /**
     * When replaying a response, we actually replay the original request.
     * If the original request went from region A -> B, the response will go from B -> A.
     * The test is simulating the scenario when the message failed to processed in region B
     * and was sent to dlq in B, and it gets replayed in B. Therefore, the original request,
     * can be sent directly without an outbound wrapper in region B.
     * However, we will not be able to fetch the parent message to update the child list.
     */
    @Test
    public void testReplayMultiRegionResponseFromOriginatingRegion() {
        // Create the message we are replaying.
        Message response = createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(contextLogger));
        String s3Key = response.getS3MessageKey();

        // Mock the actual sending logic on the spy.  We just want to verify the argument passed to it.
        doReturn(Completable.complete()).when(spiedMessageClientBase).sendKafkaMessage(any(Message.class),
                anyBoolean(), anyBoolean(), anyBoolean(), any(EventClientHolder.class));

        // Mock the downloading from S3 logic.
        when(mpfs3Helper.getAndDecodeS3File(eq(s3Key), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.just(response));

        // Simulate failed attempt to get parent message in wrong region.
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(S3ClientRx.class), any(ContextLogger.class))).thenReturn(Single.error(new Throwable()));

        // Call the method we are validating.
        spiedMessageClientBase.sendUpdatedMessageForReplay(s3Key)
                .test()
                .awaitCount(1)
                .assertResult();

        // Capture the message passed to the (mocked) sending method.
        verify(spiedMessageClientBase).sendKafkaMessage(s3MessageCaptor.capture(), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));
        Message replayedMessage = s3MessageCaptor.getValue();

        // Verify that the message we are replaying was properly "massaged" prior to replay.
        // In this case, we need to replay the original request, not the response.
        MessageRequestDetail deciderRequestDetails = response.getS3Details().getRequestDetails();
        assertEquals(deciderRequestDetails.getRequestMessageType(), replayedMessage.getMessageType());
        assertEquals(deciderRequestDetails.getRequestMessageService(), replayedMessage.getMessageService());
        assertEquals(deciderRequestDetails.getRequestPayloadSchemaName(), replayedMessage.getPayloadSchemaName());
        assertEquals(deciderRequestDetails.getRequestPayload(), replayedMessage.getPayload());
        assertEquals(deciderRequestDetails.getRequestMessageClass(), replayedMessage.getMessageClass());
        assertEquals(deciderRequestDetails.getRequestPartitionGroupConfiguration(), replayedMessage.getPartitionGroupConfiguration());
        assertTrue(new ReflectionEquals(deciderRequestDetails.getRequestMessageContext()).matches(replayedMessage.getContext()));
        assertNull(replayedMessage.getS3Details().getRequestDetails());
        assertEquals(response.getOriginatingTLRegion(), replayedMessage.getDestinationTLRegion());
    }

    private void incrementMultiRegionMessageCountAndValidateMetric() {
        assertEquals(++multiRegionMessageCount, (int) ModuleCollection.getItem(moduleContext,
                MetricRegistry.class).counter(MULTIREGION_PROCESSOR_MESSAGE_COUNT).count(), 0.0);
    }
}
