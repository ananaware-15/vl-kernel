/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerresponsev1.MessageServiceManagerCancelMessageTimerResponseV1;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerv1.MessageServiceManagerCancelMessageTimerV1;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv3.MessageServiceManagerTimerMessagePayloadV3;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.wv.utils.util.Guid;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.producer.Producer;
import org.elasticsearch.common.collect.List;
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

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.transport.MessageClientBase.APP_CONFIGURED_FOR_V2;
import static com.tracelink.dnp.sdk.context.transport.MessageClientBaseTest.assertSuccessfulPublishMultiRegionEncodedMessage;
import static com.tracelink.dnp.sdk.context.transport.MessageClientBaseTest.assertSuccessfulPublishMultiRegionFactBase;
import static com.tracelink.dnp.sdk.context.transport.MessageClientBaseTest.assertSuccessfulPublishMultiRegionMessageFile;
import static com.tracelink.dnp.sdk.context.transport.MessageClientBaseTest.assertSuccessfulSendMultiRegionRequest;
import static com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTest.AWS_SERVICE_EXCEPTION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_AWS_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_V1_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PRESIGNED_URL_PAYLOAD_SCHEMA_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PUBLISH_DATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMultiRegionResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.messageProcessingId;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INVALID_DESTINATION_REGION;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_CLASS_MISSING;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.ArgumentMatchers.same;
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
@PrepareForTest({Utils.class, MessageClientBase.class,
        ProducerRegistry.class, Producer.class, JsonSchemaManager.class, MessageAdapterV2Impl.class})
public class MessageClientRxImplTest extends MPFTestBaseHelper {

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Helper mpfs3Helper;
    private static S3ClientRx s3ClientRx;
    private static KafkaProducer<Object, String> kafkaProducer;
    private static MessageAdapterV2Impl adapter;
    private static MessageClientRxImpl messageClientRx;
    private static MessageClientRxImpl spiedMessageClientRx;
    private static Vertx vertx;
    private static HeadersInternalRequestHeaderV2 messageClientHeaders;
    private static EventClientRx eventClient;

    private static Message savedInnerMessage;
    private static Message capturedKafkaMessage;
    private static Message savedOutboundMessage;

    @Captor
    private static ArgumentCaptor<Message> s3MessageCaptor = ArgumentCaptor.forClass(Message.class);
    @Captor
    private static ArgumentCaptor<Message> savedMessageCaptor = ArgumentCaptor.forClass(Message.class);
    @Captor
    private static ArgumentCaptor<Message> kafkaMessageCaptor = ArgumentCaptor.forClass(Message.class);

    private static final String INVALID_PRESIGNED_URL_ERROR_MESSAGE = "Failed to copy presigned url for payload";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MessageClientRxImplTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MessageClientRxImplTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).build();
        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));
        var verticleMessenger = new VerticleMessenger(VERTX, moduleContext);
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        mpfs3Helper = mock(MPFS3Helper.class);
        s3ClientRx = mock(S3ClientRx.class);
        MPFBaseUtil.mockS3GetModeledBytes(s3ClientRx, contextLogger, true);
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
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenAnswer(invocation -> Single.just(Json.encode(invocation.getArgument(1))));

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
        when(adapter.uploadMessageToS3(any(Message.class), any(S3ClientRx.class),
                any(MPFS3Helper.class), anyBoolean()))
                .thenAnswer(invocation -> {
                    Message message = invocation.getArgument(0);
                    return Single.just(Pair.of(message.getS3MessageKey(), message));
                });
        when(adapter.createKafkaMessage(anyString(), any(Message.class), any()))
                .thenReturn(Single.just(new KafkaOutboundMessageWrapper("topic_name", "payload_json", "message_type")));
        whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(adapter);

        mockStatic(MessageAdapterV2Impl.class);
        when(MessageAdapterV2Impl.createUploadMessageAdapter(any(MPFS3Helper.class), any(ModuleContext.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class))).thenReturn(Single.just(adapter));

        TransportClientRx clients = mock(TransportClientRx.class);
        eventClient = mock(EventClientRx.class);
        DnpContextRx context = mock(DnpContextRx.class);

        initGetModelObjectTreeMock("src/test/resources/data/mpf/messageclient/getModeledObjectTree.json",
                eventClient);
        doReturn(clients).when(context).transport();
        doReturn(eventClient).when(clients).events();
        doReturn(contextLogger).when(context).log();

        vertx = mock(Vertx.class);
        messageClientHeaders = createMockHeadersInternalRequestHeaderV2();
        messageClientRx = new MessageClientRxImpl(contextLogger,
                messageClientHeaders,
                moduleContext,
                vertx,
                eventClient, contextReqs);
        spiedMessageClientRx = spy(messageClientRx);
        spiedMessageClientRx.initialize(context);

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());
    }

    @Test
    public void publishV1FactFailureWrongVersionTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.publishFact(FACT_V1_MESSAGE_TYPE, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(IllegalArgumentException.class)
                .assertError(err -> APP_CONFIGURED_FOR_V2.equals(err.getMessage()));
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void publishV1FactMessageOptionsFailure() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.publishFact(FACT_V1_MESSAGE_TYPE, tlObject,
                        new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                                .withProcessNetworkId("test")))
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailureAndMessage(IllegalArgumentException.class,
                        String.format(MESSAGE_CLASS_MISSING, FACT_V1_MESSAGE_TYPE));
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void publishV2FactSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishV2FactPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedPayload));
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class),
                any(S3ClientRx.class), any(ContextLogger.class));
        assertEquals(outgoingMessage.getPayload(), updatedPayload);
    }

    @Test
    public void publishV2FactPresignedUrlFailureTest() {
        presignedUrlFailureTest(spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE_PRESIGNED_URL,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl")));
    }

    @Test
    public void publishV2FactSuccessConfiguredForV1Test() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishV2FactWithProcessNetworkIdSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "testPnwId";
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject,
                        new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                                .withProcessNetworkId(pnwId)))
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(pnwId, outgoingMessage.getContext().getHeaders().getProcessNetworkId());
        verify(adapter, times(1)).uploadMessageToS3(any(Message.class),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(S3ClientRx.class),
                any(ContextLogger.class));
    }

    @Test
    public void publishV2MultiRegionFactWithMessageOptionsSuccessTest() {
        String pnwId = "testPnwId";
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, new HelloRequest(),
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId))
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withFailOnInvalidPartitionGroup(true)
                                        .withPartitionKey(PARTITION_KEY)))
                .test()
                .awaitCount(1)
                .assertResult();
        verifyMultiRegionMessage();
        assertSuccessfulPublishMultiRegionFactBase(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertSuccessfulPublishMultiRegionEncodedMessage(savedInnerMessage, savedOutboundMessage);

        assertEquals(CURRENT_TL_REGION, savedInnerMessage.getOriginatingTLRegion());
        assertEquals(CURRENT_TL_REGION, savedOutboundMessage.getOriginatingTLRegion());
        assertEquals(CURRENT_TL_REGION, savedOutboundMessage.getDestinationTLRegion());
        assertEquals(pnwId, savedInnerMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(pnwId, savedOutboundMessage.getContext().getHeaders().getProcessNetworkId());
        assertTrue(savedInnerMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARTITION_GROUP_NAME, savedInnerMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, savedInnerMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertNull(savedOutboundMessage.getPartitionGroupConfiguration());
    }

    @Test
    public void publishV2MultiRegionFactLargeMessageSuccessTest() {
        String pnwId = "testPnwId";
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload().withId("a".repeat(MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)),
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId)))
                .test()
                .awaitCount(1)
                .assertResult();
        verifyMultiRegionMessage();
        assertSuccessfulPublishMultiRegionFactBase(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertSuccessfulPublishMultiRegionMessageFile(savedInnerMessage, savedOutboundMessage);

        assertEquals(pnwId, savedInnerMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(pnwId, savedOutboundMessage.getContext().getHeaders().getProcessNetworkId());
    }

    @Test
    public void publishV2MultiRegionFactUnavailableRegionSuccessTest() {
        mockUnavailableRegionUtils();
        String pnwId = "testPnwId";
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(),
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId)))
                .test()
                .awaitCount(1)
                .assertResult();
        verifyMultiRegionMessage();
        assertSuccessfulPublishMultiRegionFactBase(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertSuccessfulPublishMultiRegionEncodedMessage(savedInnerMessage, savedOutboundMessage);

        assertNull(savedInnerMessage.getOriginatingTLRegion());
        assertNull(savedOutboundMessage.getOriginatingTLRegion());
        assertNull(savedOutboundMessage.getDestinationTLRegion());
        assertEquals(pnwId, savedInnerMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(pnwId, savedOutboundMessage.getContext().getHeaders().getProcessNetworkId());
    }

    @Test
    public void publishV2SameRegionFactSuccessTest() {
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, new MPFBaseUtil.MessagePayload(),
                        new AdminMessageOptions().withDestinationRegion(CURRENT_TL_REGION)
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)))
                .test()
                .awaitCount(1)
                .assertResult();
        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, outgoingMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getOriginatingTLRegion());
        assertFalse(outgoingMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertNull(outgoingMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertEquals(PARTITION_GROUP_NAME, outgoingMessage.getPartitionGroupConfiguration().getPartitionGroupName());
    }

    @Test
    public void publishV2FactWithInvalidDestinationRegionTest() {
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, new MPFBaseUtil.MessagePayload(),
                        new AdminMessageOptions().withDestinationRegion(CURRENT_AWS_REGION))
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(IllegalArgumentException.class,
                        String.format(INVALID_DESTINATION_REGION, CURRENT_AWS_REGION));
        Mockito.verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }

    @Test
    public void startMessageProcessingFailureWrongVersionTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.startMessageProcessing(DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE)
                .doOnComplete(() -> System.out.println("start message processing succeeded."))
                .doOnError(e -> System.out.println("start message processing error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(IllegalArgumentException.class)
                .assertError(err -> APP_CONFIGURED_FOR_V2.equals(err.getMessage()));
        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(MessageInternal.class),
                any(Timer.Sample.class), any(MPFContextReqsCarrier.class));
    }

    @Test
    public void sendRequestSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendUnpauseMessageFlowSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.unpauseMessageFlow(tlObject, messageProcessingId, PUBLISH_DATE, OWNER_ID)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(true));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(s3ClientRx, times(1)).getUnmodeledObjectAsBytes(any(), any());
    }

    @Test
    public void sendUnpauseMessageFlowSuccessLegacyS3Test() {
        String messageProcessingId = "Message-Flow-Request-" + Guid.type1();
        String key = MPFS3Helper.generateStaticS3KeyForV2Message(messageProcessingId, OWNER_ID, PUBLISH_DATE, MPFBaseUtil.DATASPACE);
        when(s3ClientRx.getUnmodeledObjectAsBytes(eq(S3TypeEnum.STATIC), eq(key)))
                .thenReturn(Maybe.empty());
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.unpauseMessageFlow(tlObject, messageProcessingId, PUBLISH_DATE, OWNER_ID)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(true));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(s3ClientRx, times(1)).getUnmodeledObjectAsBytes(any(), eq(key));
        String legacyKey = MPFS3Helper.generateStaticLegacyS3Key(messageProcessingId, OWNER_ID, PUBLISH_DATE, MPFBaseUtil.DATASPACE);
        verify(s3ClientRx, times(1)).getUnmodeledObjectAsBytes(any(), eq(legacyKey));
    }

    @Test
    public void sendUnpauseMessageFlowEmptyFieldsErrorTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.unpauseMessageFlow(tlObject, null, PUBLISH_DATE, OWNER_ID)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(error -> StringUtils.contains(error.getMessage(), "messageProcessingId"));
        spiedMessageClientRx.unpauseMessageFlow(tlObject, messageProcessingId, null, OWNER_ID)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(error -> StringUtils.contains(error.getMessage(), "originalPublishedDate"));
        spiedMessageClientRx.unpauseMessageFlow(tlObject, messageProcessingId, PUBLISH_DATE, null)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(error -> StringUtils.contains(error.getMessage(), "ownerId"));
        spiedMessageClientRx.unpauseMessageFlow(null, messageProcessingId, PUBLISH_DATE, OWNER_ID)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(error -> StringUtils.contains(error.getMessage(), "payload"));

        verify(adapter, never()).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(s3ClientRx, never()).getUnmodeledObjectAsBytes(any(), any());
    }

    @Test
    public void sendUnpauseMessageFlowErrorEmptyPathResultTest() {
        when(s3ClientRx.getUnmodeledObjectAsBytes(any(), any())).thenReturn(Maybe.empty());
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.unpauseMessageFlow(tlObject, messageProcessingId, PUBLISH_DATE, OWNER_ID)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(error -> StringUtils.contains(error.getMessage(), "Message being unpaused does not exist for"));

        verify(adapter, never()).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(s3ClientRx, times(2)).getUnmodeledObjectAsBytes(any(), any());
    }

    @Test
    public void sendUnpauseMessageFlowErrorNotPausedTest() {
        MPFBaseUtil.mockS3GetModeledBytes(s3ClientRx, contextLogger, false);
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.unpauseMessageFlow(tlObject, messageProcessingId, PUBLISH_DATE, OWNER_ID)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(error -> StringUtils.contains(error.getMessage(), "Message flow being unpaused is not in a paused state:"));

        verify(adapter, never()).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(s3ClientRx, times(1)).getUnmodeledObjectAsBytes(any(), any());
    }

    @Test
    public void sendUnpauseMessageFlowErrorNotAMessageFlowTest() {
        byte[] bytes = Json.encode(
                MPFBaseUtil.createMockDeciderMessage(contextLogger, new MPFBaseUtil.MessagePayload()))
                .getBytes(StandardCharsets.UTF_8);
        when(s3ClientRx.getUnmodeledObjectAsBytes(any(), any())).thenReturn(Maybe.just(bytes));
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.unpauseMessageFlow(tlObject, messageProcessingId, PUBLISH_DATE, OWNER_ID)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(error -> StringUtils.contains(error.getMessage(), "Message being unpaused is not a message flow:"));

        verify(adapter, never()).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(s3ClientRx, times(1)).getUnmodeledObjectAsBytes(any(), any());
    }

    @Test
    public void sendRequestPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedPayload));
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE_PRESIGNED_URL, DECIDER_MESSAGE_SERVICE, tlObject)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                messageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = messageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class),
                any(S3ClientRx.class), any(ContextLogger.class));
        assertEquals(outgoingMessage.getPayload(), updatedPayload);
    }

    @Test
    public void sendRequestPresignedUrlFailureTest() {
        presignedUrlFailureTest(spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE_PRESIGNED_URL, DECIDER_MESSAGE_SERVICE,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl")));
    }

    @Test
    public void sendRequestConfiguredForV1SuccessTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestWithMsgOptsNullFailureTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject, null)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailure(err -> err.getMessage().equals("messageOptions cannot be null"))
                .assertFailure(IllegalArgumentException.class);

        verify(adapter, times(0)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestWithNullRetrialConfigSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject, new MessageOptions())
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        Mockito.verify(adapter).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(EnvironmentUtils.getDefaultParkMessageMaxRetryCount(),
                outgoingMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(EnvironmentUtils.getDefaultParkMessageBackoffSeconds(),
                outgoingMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
    }

    @Test
    public void sendRequestWithMessageOptionsSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "testPnwId";
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject,
                        new MessageOptions().withRetrialConfiguration(new MessageRetrialConfiguration().withMaxRetryCount(2).withParkBackOffInSeconds(10))
                                .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId(pnwId))
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withPartitionKey(PARTITION_KEY)))
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitCount(1)
                .assertResult();

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message message = s3MessageCaptor.getValue();
        assertEquals(2, message.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(10, message.getRetrialConfiguration().getParkBackOffInSeconds());
        assertFalse(message.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARTITION_GROUP_NAME, message.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, message.getPartitionGroupConfiguration().getPartitionKey());
        assertEquals(pnwId, message.getContext().getHeaders().getProcessNetworkId());
        verify(adapter, times(1)).uploadMessageToS3(any(Message.class),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendMultiRegionRequestWithMessageOptionsSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "testPnwId";
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withMaxRetryCount(2).withParkBackOffInSeconds(10);
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject,
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withRetrialConfiguration(mockRetrialConfig)
                                .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId(pnwId))
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withFailOnInvalidPartitionGroup(true)))
                .test()
                .awaitCount(1)
                .assertResult();

        verifyMultiRegionMessage();
        assertSuccessfulSendMultiRegionRequest(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertSuccessfulPublishMultiRegionEncodedMessage(savedInnerMessage, savedOutboundMessage);
        assertEquals(mockRetrialConfig.getMaxRetryCount(),
                savedInnerMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(mockRetrialConfig.getMaxRetryCount(),
                savedOutboundMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(mockRetrialConfig.getParkBackOffInSeconds(),
                savedInnerMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertEquals(mockRetrialConfig.getParkBackOffInSeconds(),
                savedOutboundMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertTrue(savedInnerMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARTITION_GROUP_NAME, savedInnerMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(savedOutboundMessage.getPartitionGroupConfiguration());

        assertEquals(pnwId, savedInnerMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(pnwId, savedOutboundMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(CURRENT_TL_REGION, savedInnerMessage.getOriginatingTLRegion());
        assertEquals(CURRENT_TL_REGION, savedOutboundMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, savedOutboundMessage.getOriginatingTLRegion());
    }

    @Test
    public void sendMultiRegionRequestWithLargeMessageSuccessTest() {
        TLObject tlObject = new MPFBaseUtil.MessagePayload().withId("a".repeat(MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT));
        String pnwId = "testPnwId";
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withMaxRetryCount(2).withParkBackOffInSeconds(10);
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject,
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withRetrialConfiguration(mockRetrialConfig)
                                .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId(pnwId)))
                .test()
                .awaitCount(1)
                .assertResult();

        verifyMultiRegionMessage();
        assertSuccessfulSendMultiRegionRequest(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertSuccessfulPublishMultiRegionMessageFile(savedInnerMessage, savedOutboundMessage);
        assertEquals(mockRetrialConfig.getMaxRetryCount(),
                savedInnerMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(mockRetrialConfig.getMaxRetryCount(),
                savedOutboundMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(mockRetrialConfig.getParkBackOffInSeconds(),
                savedInnerMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertEquals(mockRetrialConfig.getParkBackOffInSeconds(),
                savedOutboundMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertEquals(pnwId, savedInnerMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(pnwId, savedOutboundMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(CURRENT_TL_REGION, savedInnerMessage.getOriginatingTLRegion());
        assertEquals(CURRENT_TL_REGION, savedOutboundMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, savedOutboundMessage.getOriginatingTLRegion());
    }

    @Test
    public void sendMultiRegionRequestWithUnavailableRegionUtilsTest() {
        mockUnavailableRegionUtils();
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, new HelloRequest(),
                        new AdminMessageOptions().withDestinationRegion(OTHER_REGION))
                .test()
                .awaitCount(1)
                .assertResult();

        verifyMultiRegionMessage();
        assertSuccessfulSendMultiRegionRequest(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertSuccessfulPublishMultiRegionEncodedMessage(savedInnerMessage, savedOutboundMessage);
        assertNull(savedInnerMessage.getOriginatingTLRegion());
        assertNull(savedOutboundMessage.getDestinationTLRegion());
        assertNull(savedOutboundMessage.getOriginatingTLRegion());
    }

    @Test
    public void sendSameRegionRequestTest() {
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, new HelloRequest(),
                        new AdminMessageOptions().withDestinationRegion(CURRENT_TL_REGION))
                .test()
                .awaitCount(1)
                .assertResult();

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(DECIDER_MESSAGE_TYPE, outgoingMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getOriginatingTLRegion());
    }

    @Test
    public void sendRequestWithInvalidDestinationRegionTest() {
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE,
                        new MPFBaseUtil.MessagePayload(),
                        new AdminMessageOptions().withDestinationRegion(CURRENT_AWS_REGION))
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(IllegalArgumentException.class,
                        String.format(INVALID_DESTINATION_REGION, CURRENT_AWS_REGION));
        Mockito.verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture(),
                any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }

    @Test
    public void submitMessageTimerSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE, tlObject, 5000)
                .doOnComplete(() -> System.out.println("Message timer submission succeeded."))
                .doOnError(e -> System.out.println("Message timer submission error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV3 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV3.class);
        assertNull(payload.getData().getRegion());
        assertFalse(payload.getData().getIsRecurring());
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(),
                        MessageServiceManagerTimerMessagePayloadV3.class).getData().getTimerName(),
                "TimerName");
    }

    @Test
    public void submitMessageMultiRegionTimerSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String destinationRegion = "tl-eu-region";
        AdminMessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(destinationRegion);
        spiedMessageClientRx.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE, tlObject, 5000, messageOptions)
                .doOnComplete(() -> System.out.println("Message timer submission succeeded."))
                .doOnError(e -> System.out.println("Message timer submission error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV3 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV3.class);
        assertEquals(destinationRegion, payload.getData().getRegion());
        assertFalse(payload.getData().getIsRecurring());
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(),
                        MessageServiceManagerTimerMessagePayloadV3.class).getData().getTimerName(),
                "TimerName");
    }

    @Test
    public void submitMessageMultiRegionTimerInvalidRegionTest() {
        TLObject tlObject = new HelloRequest();
        String destinationRegion = "fake-region";
        AdminMessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(destinationRegion);
        spiedMessageClientRx.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE, tlObject, 5000, messageOptions)
                .doOnComplete(() -> System.out.println("Message timer submission succeeded."))
                .doOnError(e -> System.out.println("Message timer submission error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(IllegalArgumentException.class);
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }

    @Test
    public void submitMessageTimerPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedPayload));
        spiedMessageClientRx.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject, 5000)
                .doOnComplete(() -> System.out.println("Message timer submission succeeded."))
                .doOnError(e -> System.out.println("Message timer submission error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME),
                any(Message.class),  any(S3ClientRx.class), any(ContextLogger.class));
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(), MessageServiceManagerTimerMessagePayloadV3.class)
                .getData().getPayload(), updatedPayload);
    }

    @Test
    public void submitMessageTimerPresignedUrlFailureTest() {
        presignedUrlFailureTest(spiedMessageClientRx.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl"), 5000));
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_days() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", FACT_MESSAGE_TYPE, tlObject, 5000,
                        3, TimeUnit.DAYS)
                .doOnComplete(() -> System.out.println("Message timer submission succeeded."))
                .doOnError(e -> System.out.println("Message timer submission error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV3 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV3.class);
        assertNull(payload.getData().getRegion());
        assertTrue(payload.getData().getIsRecurring());
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Hours() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                        3, TimeUnit.HOURS)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV3 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV3.class);
        assertNull(payload.getData().getRegion());
        assertTrue(payload.getData().getIsRecurring());
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Minutes() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                        3, TimeUnit.MINUTES)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV3 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV3.class);
        assertNull(payload.getData().getRegion());
        assertTrue(payload.getData().getIsRecurring());
    }

    @Test
    public void submitRecurringMessageTimerPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedPayload));
        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject, 5000,
                        3, TimeUnit.MINUTES)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class),
                any(S3ClientRx.class), any(ContextLogger.class));
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(), MessageServiceManagerTimerMessagePayloadV3.class)
                .getData().getPayload(), updatedPayload);
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV3.class).getData().getTimerName(),
                "TimerName");
    }

    @Test
    public void submitRecurringMessageTimerMultiRegionSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String destinationRegion = "tl-eu-region";
        AdminMessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(destinationRegion);
        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", FACT_MESSAGE_TYPE, tlObject, 5000,
                        3, TimeUnit.DAYS, messageOptions)
                .doOnComplete(() -> System.out.println("Message timer submission succeeded."))
                .doOnError(e -> System.out.println("Message timer submission error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV3 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV3.class);
        assertEquals(destinationRegion, payload.getData().getRegion());
        assertTrue(payload.getData().getIsRecurring());
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(),
                        MessageServiceManagerTimerMessagePayloadV3.class).getData().getTimerName(),
                "TimerName");
    }

    @Test
    public void submitRecurringMessageTimerMultiRegionInvalidRegionTest() {
        TLObject tlObject = new HelloRequest();
        String destinationRegion = "invalid-region";
        AdminMessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(destinationRegion);
        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", FACT_MESSAGE_TYPE, tlObject, 5000,
                        3, TimeUnit.DAYS, messageOptions)
                .doOnComplete(() -> System.out.println("Message timer submission succeeded."))
                .doOnError(e -> System.out.println("Message timer submission error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(IllegalArgumentException.class);
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(
                s3MessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }

    @Test
    public void submitRecurringMessageTimerPresignedUrlFailureTest() {
        presignedUrlFailureTest(spiedMessageClientRx.submitRecurringMessageTimer("TimerName",
                FACT_MESSAGE_TYPE_PRESIGNED_URL,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl"),
                5000, 3, TimeUnit.MINUTES));
    }

    @Test
    public void timerPublishFactSuccessTest() {
        TLObject tlObject = new HelloRequest();
        TimerFactHolder factHolder = new TimerFactHolder(
                messageClientRx, FACT_MESSAGE_TYPE,
                tlObject, "AuthTokenOVERWRITE",
                "licensePlateOVERWRITE",
                "localCode",
                "pnId",
                "contextualOwner",
                "ownerId", "", "{\"id\":\"value\"}")
                .withDestinationRegion(CURRENT_TL_REGION);
        spiedMessageClientRx.timerPublishFact(factHolder)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
    }

    @Test
    public void timerPublishFactNullDestinationRegionTest() {
        TLObject tlObject = new HelloRequest();
        TimerFactHolder factHolder = new TimerFactHolder(
                messageClientRx, FACT_MESSAGE_TYPE,
                tlObject, "AuthTokenOVERWRITE",
                "licensePlateOVERWRITE",
                "localCode",
                "pnId",
                "contextualOwner",
                "ownerId", "", "{\"id\":\"value\"}")
                .withDestinationRegion(null);

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishFact(factHolder)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                messageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));

        Message processedMessage = messageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, processedMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, processedMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, processedMessage.getOriginatingTLRegion());
    }

    @Test
    public void timerPublishFactMultiRegionSuccessTest() {
        TLObject tlObject = new HelloRequest();
        TimerFactHolder factHolder = new TimerFactHolder(
                messageClientRx, FACT_MESSAGE_TYPE,
                tlObject, "AuthTokenOVERWRITE",
                "licensePlateOVERWRITE",
                "localCode",
                "pnId",
                "contextualOwner",
                "ownerId", "", "{\"id\":\"value\"}")
                .withDestinationRegion(OTHER_REGION);

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishFact(factHolder)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                messageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));

        Message processedMessage = messageCaptor.getValue();
        assertEquals(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE, processedMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, processedMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, processedMessage.getOriginatingTLRegion());
        assertEquals(OTHER_REGION, decodeOutboundPayload(processedMessage.getPayload())
                .getData().getDestinationTLRegion());
    }

    @Test
    public void timerPublishMultipleMessageSuccessTest() {
        TLObject tlObject = new HelloRequest();
        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        String licensePlate1 = "licensePlateOVERWRITE";
        String licensePlate2 = "licensePlateOVERWRITE2";
        String contextualOwnerId = "factContextualOwner";
        String ownerId = "factOwnerId";
        String originalOwnerId = messageClientHeaders.getContext().getOwnerId();
        String originalContextualOwnerId = messageClientHeaders.getContextualOwner();

        TimerFactHolder.Builder factBuilder = new TimerFactHolder.Builder();
        factBuilder.setMessageClient(messageClientRx);
        factBuilder.setMessageType(FACT_MESSAGE_TYPE);
        factBuilder.setPayload(tlObject);
        factBuilder.setAuthzToken("AuthTokenOVERWRITE");
        factBuilder.setLicensePlate(licensePlate1);
        factBuilder.setLocalizationCode("localCode");
        factBuilder.setProcessNetworkId("pnId");
        factBuilder.setContextualOwner(contextualOwnerId);
        factBuilder.setOwnerId(ownerId);
        factBuilder.setStack("");
        factBuilder.setHeaderStack("{\"id\":\"value\"}");
        factBuilder.setDestinationRegion(CURRENT_TL_REGION);
        factBuilder.setPartitionGroup(PARTITION_GROUP_NAME);

        TimerFactHolder.Builder factBuilder2 = new TimerFactHolder.Builder();
        factBuilder2.setMessageClient(messageClientRx);
        factBuilder2.setMessageType(FACT_MESSAGE_TYPE);
        factBuilder2.setPayload(tlObject);
        factBuilder2.setAuthzToken("AuthTokenOVERWRITE2");
        factBuilder2.setLicensePlate(licensePlate2);
        factBuilder2.setLocalizationCode("localCode");
        factBuilder2.setProcessNetworkId("pnId");
        factBuilder2.setContextualOwner(contextualOwnerId);
        factBuilder2.setOwnerId(ownerId);
        factBuilder2.setStack("");
        factBuilder2.setHeaderStack("{\"id\":\"value\"}");
        factBuilder2.setDestinationRegion(CURRENT_TL_REGION);
        factBuilder2.setPartitionGroup(PARTITION_GROUP_NAME2);

        Message parentMessage = createMockDeciderMessage(contextLogger);
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage);
        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .andThen(spiedMessageClientRx.timerPublishFact(factBuilder.build()))
                .andThen(spiedMessageClientRx.timerPublishFact(factBuilder2.build()))
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(3)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(3)).uploadMessageToS3(
                messageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Set<String> savedMessageLicensePlates = messageCaptor.getAllValues().stream().map(message ->
                message.getContext().getHeaders().getLicensePlate()).collect(Collectors.toSet());
        assertEquals(messageClientHeaders.getContextualOwner(), originalContextualOwnerId);
        assertEquals(messageClientHeaders.getContext().getOwnerId(), originalOwnerId);
        assertEquals(PARTITION_GROUP_NAME2, messageCaptor.getValue().getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(savedMessageLicensePlates, Set.of(licensePlate1, licensePlate2, requestHolder.getLicensePlate()));
    }

    @Test
    public void timerPublishRequestSuccessTest() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage);
        ArgumentCaptor<Message> updatedMessage = ArgumentCaptor.forClass(Message.class);
        ArgumentCaptor<Message> outgoingMessageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), same(true), any(S3ClientRx.class)))
                .thenReturn(Single.just(parentMessage.getMessageProcessingId()));

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        Message capturedMessage = updatedMessage.getValue();
        assertEquals(capturedMessage.getS3Details().getChildList().size(), 1);
        assertEquals(capturedMessage.getMessageProcessingId(), parentMessage.getMessageProcessingId());
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageType(), DECIDER_MESSAGE_TYPE);
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageService(), DECIDER_MESSAGE_SERVICE);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                outgoingMessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = outgoingMessageCaptor.getValue();
        assertEquals(outgoingMessage.getS3MessageKey(),
                MPFS3Helper.generateStaticS3KeyForV2Message(outgoingMessage.getMessageProcessingId(),
                        requestHolder.getOwnerId(), outgoingMessage.getMessageProcessingStartedTime(),
                        outgoingMessage.getContext().getHeaders().getDataspace()));
        assertEquals(PARTITION_GROUP_NAME, outgoingMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
    }

    @Test
    public void timerPublishRequestNullRegionSuccessTest() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage, null);
        ArgumentCaptor<Message> updatedMessage = ArgumentCaptor.forClass(Message.class);
        ArgumentCaptor<Message> outgoingMessageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), same(true), any(S3ClientRx.class)))
                .thenReturn(Single.just(parentMessage.getMessageProcessingId()));

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        Message capturedMessage = updatedMessage.getValue();
        assertEquals(capturedMessage.getS3Details().getChildList().size(), 1);
        assertEquals(capturedMessage.getMessageProcessingId(), parentMessage.getMessageProcessingId());
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageType(), DECIDER_MESSAGE_TYPE);
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageService(), DECIDER_MESSAGE_SERVICE);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                outgoingMessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = outgoingMessageCaptor.getValue();
        assertEquals(outgoingMessage.getS3MessageKey(),
                MPFS3Helper.generateStaticS3KeyForV2Message(outgoingMessage.getMessageProcessingId(),
                        requestHolder.getOwnerId(), outgoingMessage.getMessageProcessingStartedTime(),
                        outgoingMessage.getContext().getHeaders().getDataspace()));
        assertEquals(DECIDER_MESSAGE_TYPE, outgoingMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getOriginatingTLRegion());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getDestinationTLRegion());
        assertEquals(PARTITION_GROUP_NAME, outgoingMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
    }

    @Test
    public void timerPublishRequestMultiRegionSuccessTest() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage, OTHER_REGION);
        ArgumentCaptor<Message> outgoingMessageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class), same(true),
                any(S3ClientRx.class));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class), same(false),
                any(S3ClientRx.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                outgoingMessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        Message outgoingMessage = outgoingMessageCaptor.getValue();
        assertEquals(outgoingMessage.getS3MessageKey(),
                MPFS3Helper.generateStaticS3KeyForV2Message(outgoingMessage.getMessageProcessingId(),
                        requestHolder.getOwnerId(), outgoingMessage.getMessageProcessingStartedTime(),
                        outgoingMessage.getContext().getHeaders().getDataspace()));
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, outgoingMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getOriginatingTLRegion());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getDestinationTLRegion());
        assertEquals(OTHER_REGION, decodeOutboundPayload(outgoingMessage.getPayload())
                .getData().getDestinationTLRegion());
        assertEquals(PARTITION_GROUP_NAME, Json.decodeValue(Json.decodeValue(outgoingMessage.getPayload(),
                ForwardingOutboundMpfMessageV1.class).getData().getAppS3Message(), Message.class)
                .getPartitionGroupConfiguration().getPartitionGroupName());
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
    }

    @Test
    public void timerPublishRequestSuccessTest_outboundRequest() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        String multiRegionMessage = Json.encode(createMockActivityMultiRegionResponseMessage(contextLogger,
                Guid.type1()));
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage);
        requestHolder.setMessageType(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE);
        requestHolder.setMessageService(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE);
        requestHolder.setPayload(new ForwardingOutboundMpfMessageV1()
                .withData(new Data().withDestinationTLRegion(OTHER_REGION)
                        .withAppS3Message(multiRegionMessage)));
        ArgumentCaptor<Message> outgoingMessageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfs3Helper, never()).saveMPFMessageToS3(any(Message.class), anyBoolean(), any(S3ClientRx.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                outgoingMessageCaptor.capture(), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
        assertEquals(PARTITION_GROUP_NAME, outgoingMessageCaptor.getValue().getPartitionGroupConfiguration().getPartitionGroupName());
        ForwardingOutboundMpfMessageV1 capturedOutgoingPayload =
                decodeOutboundPayload(outgoingMessageCaptor.getValue().getPayload());
        assertEquals(OTHER_REGION, capturedOutgoingPayload.getData().getDestinationTLRegion());
        assertEquals(multiRegionMessage, capturedOutgoingPayload.getData().getAppS3Message());
    }

    @Test
    public void timerPublishRequestSuccessTest_stackWithAdditionalFields() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage);

        JsonArray jsonStack = JsonArray.fromJson(requestHolder.getStack()).get();
        jsonStack.getJsonObject(0).put("additionalKey", "additionalValue");
        requestHolder.setStack(jsonStack.encode().get());
        ArgumentCaptor<Message> updatedMessage = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), same(true), any(S3ClientRx.class)))
                .thenReturn(Single.just(parentMessage.getMessageProcessingId()));

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        Message capturedMessage = updatedMessage.getValue();
        assertEquals(capturedMessage.getS3Details().getChildList().size(), 1);
        assertEquals(capturedMessage.getMessageProcessingId(), parentMessage.getMessageProcessingId());
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageType(), DECIDER_MESSAGE_TYPE);
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageService(), DECIDER_MESSAGE_SERVICE);
        assertEquals(PARENT_PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }

    @Test
    public void timerPublishRequestSuccessTest_emptyStack() {
        TLObject tlObject = new HelloRequest();
        TimerRequestHolder requestHolder = new TimerRequestHolder(
                messageClientRx, DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE,
                tlObject, "AuthTokenOVERWRITE",
                "licensePlateOVERWRITE",
                "localCode",
                "pnId",
                "contextualOwner",
                "ownerId", Json.encode(List.of()), "{\"id\":\"value\"}",
                3, 1, 1000L,
                null)
                .withDestinationRegion(CURRENT_TL_REGION);
        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }

    @Test
    public void timerPublishRequestSuccessTest_getParentFailure() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage);
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new DecodeException("Failed to decode message from s3")));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class),
                same(true), any(S3ClientRx.class));
        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
    }

    /**
     * Create and return a mock timer request holder where the caller of the request is the given parent message with
     * mocked s3 writes and reads for handling the child list of the request message.
     *
     * @param parentMessage Parent decider message of the mock request being published by the timer.
     * @return a mock timer request holder with the given parent message
     */
    private TimerRequestHolder mockTimerRequestHolder(Message parentMessage) {
        return mockTimerRequestHolder(parentMessage, CURRENT_TL_REGION);
    }

    private TimerRequestHolder mockTimerRequestHolder(Message parentMessage, String region) {
        TLObject tlObject = new HelloRequest();
        MessageStackEntry stack = new MessageStackEntry()
                .withMessageProcessingId(parentMessage.getMessageProcessingId())
                .withMessageType(parentMessage.getMessageType())
                .withMessageService(parentMessage.getMessageService())
                .withMessagePublishedTime(parentMessage.getMessagePublishedTime())
                .withMessageProcessingStartedTime(parentMessage.getMessageProcessingStartedTime())
                .withOwnerId(parentMessage.getContext().getPublishingOwnerId())
                .withApplicationOwnerId(parentMessage.getContext().getHeaders().getContext().getOwnerId())
                .withDataspace(parentMessage.getContext().getHeaders().getDataspace())
                .withOriginatingTLRegion(parentMessage.getOriginatingTLRegion())
                .withOriginatingApplication(parentMessage.getContext().getHeaders().getContext().getAppName());
        ArgumentCaptor<Message> updatedMessage = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(parentMessage));
        TimerRequestHolder.Builder builder = new TimerRequestHolder.Builder();
        builder.setPartitionGroup(PARTITION_GROUP_NAME);
        builder.setMessageClient(messageClientRx);
        builder.setMessageService(DECIDER_MESSAGE_SERVICE);
        builder.setMessageType(DECIDER_MESSAGE_TYPE);
        builder.setPayload(tlObject);
        builder.setAuthzToken("AuthTokenOVERWRITE");
        builder.setLicensePlate("licensePlateRequestOVERWRITE");
        builder.setLocalizationCode("localCode");
        builder.setProcessNetworkId("pnId");
        builder.setContextualOwner("contextualOwner");
        builder.setOwnerId("ownerId");
        builder.setStack(Json.encode(List.of(stack)));
        builder.setHeaderStack("{\"id\":\"value\"}");
        builder.setMaxRetryCount(3);
        builder.setCurrentRetryCount(1);
        builder.setParkBackOffInSeconds(1000L);
        builder.setTlMessageFlowState(null);
        builder.setDestinationRegion(region);
        return builder.build();
    }

    @Test
    public void cancelMessageTimerSuccessTest() {
        doReturn(Single.just(new MessageServiceManagerCancelMessageTimerResponseV1())).when(eventClient)
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), any(Class.class));

        spiedMessageClientRx.cancelMessageTimer("TimerToCancel")
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .assertResult();
        verify(eventClient, times(1))
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), any(Class.class));
    }

    @Test
    public void cancelMessageTimerErrorTest() {
        doReturn(Single.error(new NotFoundException("Endpoint not found or something"))).when(eventClient)
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), any(Class.class));

        spiedMessageClientRx.cancelMessageTimer("TimerToCancel")
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .assertError(NotFoundException.class);
        verify(eventClient, times(1))
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), any(Class.class));
    }

    @Test
    public void submitRecurringMessageTimerIntervalFailureTest() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", FACT_MESSAGE_TYPE, tlObject, 5000,
                        0, TimeUnit.DAYS)
                .doOnComplete(() -> System.out.println("Message timer submission succeeded."))
                .doOnError(e -> System.out.println("Message timer submission error encountered: " + e))
                .test()
                .assertFailure(error -> error.getMessage()
                        .equals("Message Timer recur interval cannot be less than 1."));
    }

    @Test
    public void submitRecurringMessageTimerIntervalTypeFailureTest() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", FACT_MESSAGE_TYPE, tlObject, 5000,
                        5, TimeUnit.SECONDS)
                .test()
                .assertFailure(error -> error.getMessage()
                        .equals("Message Timer recur interval type only supports days, hours and minutes."));
    }

    @Test
    public void publishFactS3V2FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(adapter.uploadMessageToS3(any(MPFPayloadBase.class), any(S3ClientRx.class),
                any(MPFS3Helper.class), anyBoolean()))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailure(error -> AWS_SERVICE_EXCEPTION.equals(error.getMessage()));

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishFactKafkaTransactionV2FailureTest() {
        TLObject tlObject = new HelloRequest();
        Mockito.when(mpfKafkaProducer.publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailure(error -> KAFKA_ERROR_THROWN.equals(error.getMessage()));

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestS3FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(adapter.uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean()))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .doOnComplete(() -> System.out.println("start message processing succeeded."))
                .doOnError(e -> System.out.println("start message processing error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailure(error -> AWS_SERVICE_EXCEPTION.equals(error.getMessage()));

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestKafkaTransactionFailureTest() {
        TLObject tlObject = new HelloRequest();
        Mockito.when(mpfKafkaProducer.publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .doOnComplete(() -> System.out.println("start message processing succeeded."))
                .doOnError(e -> System.out.println("start message processing error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailure(error -> KAFKA_ERROR_THROWN.equals(error.getMessage()));

        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), eq(false));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void multiRegionPublishFactSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject, "someEnvironment")
                .doOnComplete(() -> System.out.println("multi region publish fact succeeded."))
                .doOnError(e -> System.out.println("multi region publish fact error encountered: " + e))
                .test()
                .assertFailure(error -> CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED.equals(error.getMessage()));
    }

    @Test
    public void multiRegionStartMessageProcessingSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx
                .startMessageProcessing(DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE, "someEnvironment")
                .doOnComplete(() -> System.out.println("multi region start message processing succeeded."))
                .doOnError(e -> System.out.println("multi region start message processing error encountered: " + e))
                .test()
                .assertFailure(error -> CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED.equals(error.getMessage()));
    }

    @Test
    public void getMpfVersionV1Test() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);
        assertEquals(MPFVersion.V2, spiedMessageClientRx.getMpfVersion());
    }

    @Test
    public void getMpfVersionV2Test() {
        assertEquals(MPFVersion.V2, spiedMessageClientRx.getMpfVersion());
    }

    @Test
    public void clientNotInitializedTest() {
        MessageClientRxImpl client = new MessageClientRxImpl(contextLogger,
                messageClientHeaders,
                moduleContext,
                vertx,
                eventClient, contextReqs);
        // should not error
        assertEquals(client.getMpfVersion(), MPFVersion.V2);
    }

    /**
     * Test presigned url failure case for given test completable
     *
     * @param methodUnderTest Completable of messageClient method to test
     */
    private void presignedUrlFailureTest(Completable methodUnderTest) {
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        methodUnderTest
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailureAndMessage(MPFBadRequestException.class, INVALID_PRESIGNED_URL_ERROR_MESSAGE);

        verify(adapter, never()).uploadMessageToS3(
                any(MPFPayloadBase.class), any(S3ClientRx.class), any(MPFS3Helper.class), anyBoolean());
        verify(mpfKafkaProducer, never()).publishKafkaMessageNonTransactional(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class), any(S3ClientRx.class), any(ContextLogger.class));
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
    }
}

