/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerresponsev1.MessageServiceManagerCancelMessageTimerResponseV1;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerv1.MessageServiceManagerCancelMessageTimerV1;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.commons.lang3.NotImplementedException;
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
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.awscore.exception.AwsServiceException;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTest.AWS_SERVICE_EXCEPTION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PRESIGNED_URL_PAYLOAD_SCHEMA_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockFactMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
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

/**
 * Test class for MessageClientRxImpl.
 * <p>
 * Create 30JUN2020
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFS3Helper.class, MessageClientBase.class,
        ProducerRegistry.class, MPFConfigRetriever.class, Producer.class, Object.class,
        MessageTimerUtils.class, JsonSchemaManager.class, Schedulers.class, MessageAdapterV2Impl.class})
public class MessageClientImplTest extends MPFTestBaseHelper {

    private static ContextLogger contextLogger;
    private static MPFS3Helper mpfs3Helper;
    private static KafkaProducer<Object, String> kafkaProducer;
    private static MessageAdapterV2Impl adapter;
    private static MessageClientImpl spiedMessageClient;
    private static EventClient eventClient;

    @Captor
    private static ArgumentCaptor<Message> s3MessageCaptor = ArgumentCaptor.forClass(Message.class);

    private static final String INVALID_PRESIGNED_URL_ERROR_MESSAGE = "Failed to copy presigned url for payload";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MessageClientImplTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MessageClientImplTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();

        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        ModuleContext moduleContext = ModuleContext.builder(config).build();
        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        mpfs3Helper = mock(MPFS3Helper.class);
        S3ClientRx s3ClientRx = mock(S3ClientRx.class);
        Single<MPFKafkaMessageInternal> mpfKafkaMessageInternal = Single
                .just(createMockDeciderMPFKafkaMessageInternal(contextLogger));
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class))).thenReturn(mpfKafkaMessageInternal);
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFContextReqsCarrier.class))).thenReturn(mpfKafkaMessageInternal);
        MessageInternal messageInternal = createMockFactMessageInternal(contextLogger);
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(messageInternal)));
        when(mpfs3Helper.getS3Client(any(MPFContextReqsCarrier.class), any(Message.class)))
                .thenReturn(Single.just(s3ClientRx));
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenAnswer(invocation -> Single.just(Json.encode(invocation.getArgument(1))));

        mockStatic(MPFS3Helper.class);
        whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);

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
        when(adapter.uploadMessageToS3(any(MPFPayloadBase.class)))
                .thenReturn(Single.just(Pair.of("s3_id", new Message())));
        when(adapter.createKafkaMessage(eq("s3_id"), any(Message.class), any()))
                .thenReturn(Single.just(new KafkaOutboundMessageWrapper("topic_name", "payload_json", "message_type")));
        whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(adapter);
        mockStatic(MessageAdapterV2Impl.class);
        when(adapter.uploadMessageToS3(any(Message.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean()))
                .thenReturn(Single.just(Pair.of("s3_id", new Message())));
        when(MessageAdapterV2Impl.createUploadMessageAdapter(any(MPFS3Helper.class), any(ModuleContext.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class))).thenReturn(Single.just(adapter));

        TransportClient clients = mock(TransportClient.class);
        eventClient = mock(EventClient.class);
        DnpContext context = mock(DnpContext.class);

        initGetModelObjectTreeMock("src/test/resources/data/mpf/messageclient/getModeledObjectTree.json",
                eventClient);
        doReturn(clients).when(context).transport();
        doReturn(eventClient).when(clients).events();
        doReturn(contextLogger).when(context).log();

        Vertx vertx = mock(Vertx.class);
        MessageClientImpl messageClient = new MessageClientImpl(contextLogger,
                createMockHeadersInternalRequestHeaderV2(),
                moduleContext,
                vertx,
                eventClient, contextReqs);
        spiedMessageClient = spy(messageClient);
        spiedMessageClient.initialize(context);

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());

        TestUtils.setupThreading();
    }

    @Test
    public void publishFactV1SuccessTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(false);
        TLObject tlObject = new HelloRequest();

        spiedMessageClient.publishFact(MPFBaseUtil.FACT_V1_MESSAGE_TYPE, tlObject);

        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void publishV1FactMessageOptionsFailure() {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.publishFact(MPFBaseUtil.FACT_V1_MESSAGE_TYPE, tlObject,
                    new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                            .withProcessNetworkId("test"))).get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof IllegalArgumentException);
            assertEquals(e.getCause().getMessage(), "Message options is only compatible with V2 messages");
        }
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }


    @Test
    public void publishV2FactSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, tlObject);

        verify(adapter, times(1)).uploadMessageToS3(
                any(Message.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }


    @Test
    public void publishV2FactPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedPayload));
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject);

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), eq(outgoingMessage.getMessageProcessingId()),
                eq(outgoingMessage.getContext().getPublishingOwnerId()),
                eq(outgoingMessage.getMessageProcessingStartedTime()),
                eq(outgoingMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class), any(ContextLogger.class));
        assertTrue(presignedUrlsCaptor.getValue()
                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));
        assertEquals(outgoingMessage.getPayload(), updatedPayload);
    }

    @Test
    public void publishV2FactPresignedUrlFailureTest() {
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        presignedUrlFailureTest(spiedMessageClient.publishFact(FACT_MESSAGE_TYPE_PRESIGNED_URL,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl")));
    }

    @Test
    public void publishV2FactWithProcessNetworkIdSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "testPnwId";
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, tlObject,
                new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                        .withProcessNetworkId(pnwId)));

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(pnwId, outgoingMessage.getContext().getHeaders().getProcessNetworkId());
        verify(adapter, times(1)).uploadMessageToS3(
                any(Message.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), eq(outgoingMessage.getMessageProcessingId()),
                eq(outgoingMessage.getContext().getPublishingOwnerId()),
                eq(outgoingMessage.getMessageProcessingStartedTime()),
                eq(outgoingMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class), any(ContextLogger.class));
    }

    @Test
    public void startMessageProcessingSuccessTest() {
        MessageInternal messageInternal = createMockDeciderMessageInternal(contextLogger);
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(messageInternal)));
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(false);

        TLObject tlObject = new HelloRequest();

        spiedMessageClient.startProcessing(MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE);

        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void sendRequestSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject);

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedPayload));
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE_PRESIGNED_URL, DECIDER_MESSAGE_SERVICE, tlObject);

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), eq(outgoingMessage.getMessageProcessingId()),
                eq(outgoingMessage.getContext().getPublishingOwnerId()),
                eq(outgoingMessage.getMessageProcessingStartedTime()),
                eq(outgoingMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class), any(ContextLogger.class));
        assertTrue(presignedUrlsCaptor.getValue()
                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));
        assertEquals(outgoingMessage.getPayload(), updatedPayload);
    }

    @Test
    public void sendRequestPresignedUrlFailureTest() {
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        presignedUrlFailureTest(spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE_PRESIGNED_URL, DECIDER_MESSAGE_SERVICE,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl")));
    }

    @Test
    public void sendRequestWithMessageOptionsSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "pnwId";
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject,
                new MessageOptions().withRetrialConfiguration(new MessageRetrialConfiguration().withMaxRetryCount(2).withParkBackOffInSeconds(10))
                        .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId(pnwId)));
        Mockito.verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(2, outgoingMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(10, outgoingMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertEquals(pnwId, outgoingMessage.getContext().getHeaders().getProcessNetworkId());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), eq(outgoingMessage.getMessageProcessingId()),
                eq(outgoingMessage.getContext().getPublishingOwnerId()),
                eq(outgoingMessage.getMessageProcessingStartedTime()),
                eq(outgoingMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class), any(ContextLogger.class));
    }

    @Test
    public void submitMessageTimerSuccessTest() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClient.submitMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }


    @Test
    public void submitMessageTimerPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedPayload));
        spiedMessageClient.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject, 5000);

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME),
                eq(outgoingMessage.getMessageProcessingId()), eq(outgoingMessage.getContext().getPublishingOwnerId()),
                eq(outgoingMessage.getMessageProcessingStartedTime()),
                eq(outgoingMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class), any(ContextLogger.class));
        assertTrue(presignedUrlsCaptor.getValue()
                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(), MessageServiceManagerTimerMessagePayloadV1.class)
                .getData().getPayload(), updatedPayload);
    }

    @Test
    public void submitMessageTimerPresignedUrlFailureTest() {
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        presignedUrlFailureTest(spiedMessageClient.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl"), 5000));
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Days() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                3, TimeUnit.DAYS);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Hours() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                3, TimeUnit.HOURS);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Minutes() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                3, TimeUnit.MINUTES);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }


    @Test
    public void submitRecurringMessageTimerPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedPayload));
        spiedMessageClient.submitRecurringMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject, 5000,
                        3, TimeUnit.MINUTES);

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), eq(outgoingMessage.getMessageProcessingId()),
                eq(outgoingMessage.getContext().getPublishingOwnerId()),
                eq(outgoingMessage.getMessageProcessingStartedTime()),
                eq(outgoingMessage.getContext().getHeaders().getDataspace()), any(S3ClientRx.class), any(ContextLogger.class));
        assertTrue(presignedUrlsCaptor.getValue()
                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(), MessageServiceManagerTimerMessagePayloadV1.class)
                .getData().getPayload(), updatedPayload);
    }

    @Test
    public void submitRecurringMessageTimerPresignedUrlFailureTest() {
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        presignedUrlFailureTest(spiedMessageClient.submitRecurringMessageTimer("TimerName",
                FACT_MESSAGE_TYPE_PRESIGNED_URL,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl"),
                5000, 3, TimeUnit.MINUTES));
    }

    @Test
    public void cancelMessageTimerSuccessTest() {
        doReturn(Try.ofNullable(new MessageServiceManagerCancelMessageTimerResponseV1())).when(eventClient)
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), any(Class.class));

        spiedMessageClient.cancelMessageTimer("TimerToCancel");
        verify(eventClient, times(1))
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), any(Class.class));
    }

    @Test
    public void cancelMessageTimerErrorTest() {
        doReturn(Try.failure(new NotFoundException("Endpoint not found or something"))).when(eventClient)
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), any(Class.class));

        spiedMessageClient.cancelMessageTimer("TimerToCancel");
        verify(eventClient, times(1))
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), any(Class.class));
    }

    @Test
    public void submitRecurringMessageTimerIntervalFailureTest() throws Throwable {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                    0, TimeUnit.DAYS)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (IllegalArgumentException e) {
            assertEquals("Message Timer recur interval cannot be less than 1.", e.getMessage());
        }

        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFS3Client.class));
    }

    @Test
    public void submitRecurringMessageTimerIntervalTypeFailureTest() throws Throwable {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                    5, TimeUnit.SECONDS)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (IllegalArgumentException e) {
            assertEquals("Message Timer recur interval type only supports days, hours and minutes.", e.getMessage());
        }

        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFS3Client.class));
    }

    @Test
    public void publishFactS3V1FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(false);
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFContextReqsCarrier.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));
        try {
            spiedMessageClient.publishFact(MPFBaseUtil.FACT_V1_MESSAGE_TYPE, tlObject)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(AWS_SERVICE_EXCEPTION, throwable.getMessage());
        }

        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void publishFactKafkaV1FailureTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(false);
        TLObject tlObject = new HelloRequest();
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(
                Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));
        try {
            spiedMessageClient.publishFact(MPFBaseUtil.FACT_V1_MESSAGE_TYPE, tlObject)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(KAFKA_ERROR_THROWN, throwable.getMessage());
        }

        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void startMessageProcessingS3FailureTest() {
        TLObject tlObject = new HelloRequest();

        MessageInternal messageInternal = createMockDeciderMessageInternal(contextLogger);
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(messageInternal)));

        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFContextReqsCarrier.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(false);

        try {
            spiedMessageClient.startProcessing(MPFBaseUtil.DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(AWS_SERVICE_EXCEPTION, throwable.getMessage());
        }

        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void startMessageProcessingKafkaTransactionFailureTest() {
        TLObject tlObject = new HelloRequest();
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(
                Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        MessageInternal messageInternal = createMockDeciderMessageInternal(contextLogger);
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(messageInternal)));
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(false);
        try {
            spiedMessageClient.startProcessing(MPFBaseUtil.DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(KAFKA_ERROR_THROWN, throwable.getMessage());
        }

        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void publishFactS3V2FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(adapter.uploadMessageToS3(any(Message.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean()))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        try {
            spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, tlObject)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(AWS_SERVICE_EXCEPTION, throwable.getMessage());
        }

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishFactKafkaV2FailureTest() {
        TLObject tlObject = new HelloRequest();
        Mockito.when(mpfKafkaProducer.publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        try {
            spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, tlObject)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(KAFKA_ERROR_THROWN, throwable.getMessage());
        }

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestS3FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(adapter.uploadMessageToS3(any(Message.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean()))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        try {
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(AWS_SERVICE_EXCEPTION, throwable.getMessage());
        }

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestKafkaTransactionFailureTest() {
        TLObject tlObject = new HelloRequest();
        Mockito.when(mpfKafkaProducer.publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        try {
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .orElseThrow(e -> e);

        fail("Error scenario did not produce an error.");
    } catch (Throwable throwable) {
        assertEquals(KAFKA_ERROR_THROWN, throwable.getMessage());
    }

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void multiRegionPublishFactSuccessTest() throws Throwable {
        TLObject tlObject = new HelloRequest();

        try {
            spiedMessageClient.publishFact(MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, "someEnvironment")
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (NotImplementedException nie) {
            assertEquals(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED, nie.getMessage());
        }
    }

    @Test
    public void multiRegionStartMessageProcessingSuccessTest() throws Throwable {
        TLObject tlObject = new HelloRequest();
        MessageInternal messageInternal = createMockDeciderMessageInternal(contextLogger);
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(messageInternal)));
        try {
            spiedMessageClient.startProcessing(MPFBaseUtil.DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE,
                    "someEnvironment")
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (NotImplementedException nie) {
            assertEquals(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED, nie.getMessage());
        }
    }

    @Test
    public void getMpfVersionVTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(false);
        assertEquals(MPFVersion.V1, spiedMessageClient.getMpfVersion());
    }

    @Test
    public void getMpfVersionV2Test() {
        assertEquals(MPFVersion.V2, spiedMessageClient.getMpfVersion());
    }


    /**
     * Test presigned url failure case assuming the test method has been run
     *
     * @param methodUnderTestResult Try returned from calling the message client method being tested
     */
    private void presignedUrlFailureTest(Try<Void> methodUnderTestResult) {
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);

        assertTrue(methodUnderTestResult.isFailure());
        assertEquals(methodUnderTestResult.getCause().getMessage(), INVALID_PRESIGNED_URL_ERROR_MESSAGE);
        assertTrue(methodUnderTestResult.getCause() instanceof MPFBadRequestException);

        verify(adapter, never()).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), anyString(),
                anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class));
        assertTrue(presignedUrlsCaptor.getValue()
                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));
    }
}

