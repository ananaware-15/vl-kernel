/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerresponsev1.MessageServiceManagerCancelMessageTimerResponseV1;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerv1.MessageServiceManagerCancelMessageTimerV1;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.wv.utils.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.tuple.Pair;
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

import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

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
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EVENT_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE_BYPASS_S3;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_V1_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PRESIGNED_URL_PAYLOAD_SCHEMA_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMultiRegionResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INVALID_DESTINATION_REGION;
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
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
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
@PrepareForTest({MessageClientBase.class, JsonSchemaManager.class, MPFKafkaProducer.class, MessageAdapterV2Impl.class})
public class MessageClientRxImplTest extends MPFTestBaseHelper {

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3Helper mpfs3Helper;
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
        var verticleMessenger = new VerticleMessenger(VERTX, moduleContext, contextLogger);
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        mpfs3Helper = mock(MPFS3Helper.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        when(mpfs3Helper.saveMPFMessageToS3(any(Message.class), anyString())).thenReturn(Single.just("s3_id"));
        when(mpfs3Helper.saveMPFMessageToTransferS3(any(Message.class))).thenReturn(Single.just("s3_id"));
        Message s3Message = MPFBaseUtil.createMockDeciderMessageWithTransactionObjectId(contextLogger, new HelloRequest(), true);
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any(ContextLogger.class))).thenReturn(Single.just(s3Message));

        whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);

        mpfKafkaProducer = mock(MPFKafkaProducer.class);
        when(mpfKafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        PowerMockito.mockStatic(MPFKafkaProducer.class);
        when(MPFKafkaProducer.getInstance()).thenReturn(mpfKafkaProducer);

        adapter = mock(MessageAdapterV2Impl.class);
        when(adapter.uploadMessageToS3(any(Message.class)))
                .thenAnswer(invocation -> {
                    Message message = invocation.getArgument(0);
                    return Single.just(Pair.of(message.getS3MessageKey(), message));
                });
        when(adapter.createKafkaMessage(anyString(), any(Message.class), any(), any()))
                .thenAnswer(inv -> {
                    Message message = inv.getArgument(1);
                    return Single.just(KafkaOutboundMessageWrapper.builder()
                            .withTopicName("topic_name")
                            .withKafkaMessageJson("payload_json")
                            .withMessageType(message.getMessageType())
                            .withPauseDuration(0)
                            .withPartitionGroupConfiguration(message.getPartitionGroupConfiguration())
                            .withCallingAppName("app")
                            .withTotalMessageSize(message.getTotalMessageSize())
                            .withMessageSizeBucket("bucket")
                            .build());
                });
        whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(adapter);

        mockStatic(MessageAdapterV2Impl.class);
        when(MessageAdapterV2Impl.createUploadMessageAdapter(any(MPFS3Helper.class), any(ModuleContext.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class), any(TLContext.class))).thenReturn(Single.just(adapter));

        TransportClientRx clients = mock(TransportClientRx.class);
        eventClient = mock(EventClientRx.class);
        DnpContextRx context = mock(DnpContextRx.class);

        initGetModelObjectTreeMock("src/test/resources/data/mpf/messageclient/getModeledObjectTree.json",
                eventClient);
        doReturn(clients).when(context).transport();
        doReturn(eventClient).when(clients).events();
        doReturn(contextLogger).when(context).log();

        vertx = mock(Vertx.class);
        VertxTracer<TraceMessageOperationInformation, TLOperation> mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);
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
    public void publishV2FactSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        assertEquals(EVENT_ID, s3MessageCaptor.getValue().getParentProcessingId());
        assertFalse(s3MessageCaptor.getValue().isBypassS3());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishV2FactBypassS3Test() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE_BYPASS_S3, tlObject)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        assertEquals(EVENT_ID, s3MessageCaptor.getValue().getParentProcessingId());
        assertTrue(s3MessageCaptor.getValue().isBypassS3());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishV1FactFailureTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.publishFact(FACT_V1_MESSAGE_TYPE, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(IllegalArgumentException.class);

        verify(adapter, times(0)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void startProcessingFailureTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.startMessageProcessing(DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE)
                .test()
                .assertError(NotImplementedException.class);

        verify(adapter, times(0)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void startProcessingMRFailureTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.startMessageProcessing(DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE, "tlRegion")
                .test()
                .assertError(NotImplementedException.class);

        verify(adapter, times(0)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishV2FactPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        assertEquals(EVENT_ID, s3MessageCaptor.getValue().getParentProcessingId());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class), any(ContextLogger.class));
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

        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishV2FactWithProcessNetworkIdSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "testPnwId";
        String businessObject = "{\"test\":\"factBusinessObject\"}";
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject,
                        new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                                .withProcessNetworkId(pnwId)
                                .withBusinessObject(businessObject)))
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(pnwId, outgoingMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(businessObject, outgoingMessage.getContext().getHeaders().getBusinessObject());
        verify(adapter, times(1)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void publishV2MultiRegionFactWithMessageOptionsSuccessTest() {
        String pnwId = "testPnwId";
        String businessObject = "{\"test\":\"multiRegionFactBusinessObject\"}";
        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, new HelloRequest(),
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId)
                                        .withBusinessObject(businessObject))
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
        assertEquals(businessObject, savedInnerMessage.getContext().getHeaders().getBusinessObject());
        assertEquals(businessObject, savedOutboundMessage.getContext().getHeaders().getBusinessObject());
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
        assertSuccessfulPublishMultiRegionMessageFile(savedOutboundMessage);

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
        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, outgoingMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getOriginatingTLRegion());
        assertEquals(EVENT_ID, outgoingMessage.getParentProcessingId());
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
                .assertFailureAndMessage(MPFIllegalArgumentException.class,
                        String.format(INVALID_DESTINATION_REGION, CURRENT_AWS_REGION));
        Mockito.verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture());
    }

    @Test
    public void startMessageProcessingFailureWrongVersionTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.startMessageProcessing(DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE)
                .doOnComplete(() -> System.out.println("start message processing succeeded."))
                .doOnError(e -> System.out.println("start message processing error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(NotImplementedException.class)
                .assertError(err -> "Start Processing is no longer implemented".equals(err.getMessage()));
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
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

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        assertEquals(EVENT_ID, s3MessageCaptor.getValue().getParentProcessingId());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE_PRESIGNED_URL, DECIDER_MESSAGE_SERVICE, tlObject)
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(messageCaptor.capture());
        assertEquals(EVENT_ID, messageCaptor.getValue().getParentProcessingId());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class),
                any(ContextLogger.class));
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

        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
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
                .assertFailure(MPFIllegalArgumentException.class);

        verify(adapter, times(0)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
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

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(EnvironmentUtils.getDefaultParkMessageMaxRetryCount(),
                outgoingMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(EnvironmentUtils.getDefaultParkMessageBackoffSeconds(),
                outgoingMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void sendRequestWithMessageOptionsSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "testPnwId";
        String businessObject = "{\"test\":\"requestBusinessObject\"}";
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject,
                        new MessageOptions().withRetrialConfiguration(new MessageRetrialConfiguration().withMaxRetryCount(2).withParkBackOffInSeconds(10))
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId)
                                        .withBusinessObject(businessObject))
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withPartitionKey(PARTITION_KEY)))
                .doOnComplete(() -> System.out.println("Send Request succeeded."))
                .doOnError(e -> System.out.println("Send Request error encountered: " + e))
                .test()
                .awaitCount(1)
                .assertResult();

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
        Message message = (Message) s3MessageCaptor.getValue();
        assertEquals(2, message.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(10, message.getRetrialConfiguration().getParkBackOffInSeconds());
        assertFalse(message.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARTITION_GROUP_NAME, message.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, message.getPartitionGroupConfiguration().getPartitionKey());
        assertEquals(pnwId, message.getContext().getHeaders().getProcessNetworkId());
        assertEquals(businessObject, message.getContext().getHeaders().getBusinessObject());
        verify(adapter, times(1)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendMultiRegionRequestWithMessageOptionsSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "testPnwId";
        String businessObject = "{\"test\":\"multiRegionRequestBusinessObject\"}";
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withMaxRetryCount(2).withParkBackOffInSeconds(10);
        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject,
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withRetrialConfiguration(mockRetrialConfig)
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId)
                                        .withBusinessObject(businessObject))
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
        assertEquals(businessObject, savedInnerMessage.getContext().getHeaders().getBusinessObject());
        assertEquals(businessObject, savedOutboundMessage.getContext().getHeaders().getBusinessObject());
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
        assertSuccessfulPublishMultiRegionMessageFile(savedOutboundMessage);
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

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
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
                .assertFailureAndMessage(MPFIllegalArgumentException.class,
                        String.format(INVALID_DESTINATION_REGION, CURRENT_AWS_REGION));
        Mockito.verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture());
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
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertNull(payload.getData().getRegion());
        assertFalse(payload.getData().getIsRecurring());
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(),
                        MessageServiceManagerTimerMessagePayloadV5.class).getData().getTimerName(),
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
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertEquals(destinationRegion, Json.decodeValue(payload.getData().getJsonBlob(), TimerJsonData.class).getDestinationRegion());
        assertFalse(payload.getData().getIsRecurring());
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(),
                        MessageServiceManagerTimerMessagePayloadV5.class).getData().getTimerName(),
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
                .assertError(MPFIllegalArgumentException.class);
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verifyNoInteractions(adapter);
    }

    @Test
    public void submitMessageTimerPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        spiedMessageClientRx.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject, 5000)
                .doOnComplete(() -> System.out.println("Message timer submission succeeded."))
                .doOnError(e -> System.out.println("Message timer submission error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME),
                any(Message.class), any(ContextLogger.class));
        Message outgoingMessage = s3MessageCaptor.getValue();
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
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertNull(payload.getData().getRegion());
        assertTrue(payload.getData().getIsRecurring());
        assertTrue(payload.getData().getIsRecurring());
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Hours() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                        3, TimeUnit.HOURS)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertNull(payload.getData().getRegion());
        assertTrue(payload.getData().getIsRecurring());
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Minutes() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                        3, TimeUnit.MINUTES)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertNull(payload.getData().getRegion());
        assertTrue(payload.getData().getIsRecurring());
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
    }

    @Test
    public void submitRecurringMessageTimerPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        spiedMessageClientRx.submitRecurringMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject, 5000,
                        3, TimeUnit.MINUTES)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class), any(ContextLogger.class));
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class).getData().getTimerName(),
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
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertEquals(destinationRegion, Json.decodeValue(payload.getData().getJsonBlob(), TimerJsonData.class).getDestinationRegion());
        assertTrue(payload.getData().getIsRecurring());
        assertEquals(Json.decodeValue(outgoingMessage.getPayload(),
                        MessageServiceManagerTimerMessagePayloadV5.class).getData().getTimerName(),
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
                .assertError(MPFIllegalArgumentException.class);
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(
                s3MessageCaptor.capture());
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
        TimerFactHolder factHolder = new TimerFactHolder.Builder<>()
                .setMessageClient(messageClientRx)
                .setMessageType(FACT_MESSAGE_TYPE)
                .setPayload(tlObject)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localCode")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("")
                .setHeaderStack("{\"id\":\"value\"}")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setPartitionGroup(PARTITION_GROUP_NAME)
                .build();
        ArgumentCaptor<KafkaOutboundMessageWrapper> kafkaWrapperCaptor =
                ArgumentCaptor.forClass(KafkaOutboundMessageWrapper.class);

        spiedMessageClientRx.timerPublishFact(factHolder)
                .test()
                .awaitCount(1);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(kafkaWrapperCaptor.capture());
        verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
        assertFalse(s3MessageCaptor.getValue().isBypassS3());
        verify(mpfs3Helper).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        assertEquals(PARTITION_GROUP_NAME, kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getPartitionKey());
    }

    @Test
    public void timerPublishFactTargetAppTest() {
        String targetApp = "target-app";
        TLObject tlObject = new HelloRequest();
        TimerFactHolder factHolder = new TimerFactHolder.Builder<>()
                .setMessageClient(messageClientRx)
                .setMessageType(FACT_MESSAGE_TYPE)
                .setPayload(tlObject)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localCode")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("")
                .setHeaderStack("{\"id\":\"value\"}")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setPartitionGroup(PARTITION_GROUP_NAME)
                .setTargetApplication(targetApp)
                .build();
        ArgumentCaptor<KafkaOutboundMessageWrapper> kafkaWrapperCaptor =
                ArgumentCaptor.forClass(KafkaOutboundMessageWrapper.class);

        spiedMessageClientRx.timerPublishFact(factHolder)
                .test()
                .awaitCount(1);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(kafkaWrapperCaptor.capture());
        verify(adapter).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(adapter).createKafkaMessage(anyString(), any(MPFPayloadBase.class), isNull(), eq(targetApp));
        verify(mpfs3Helper).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        assertEquals(PARTITION_GROUP_NAME, kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getPartitionKey());
    }

    @Test
    public void timerPublishFactBypassS3Test() {
        String targetApp = "target-app";
        TLObject tlObject = new HelloRequest();
        TimerFactHolder factHolder = new TimerFactHolder.Builder<>()
                .setMessageClient(messageClientRx)
                .setMessageType(FACT_MESSAGE_TYPE_BYPASS_S3)
                .setPayload(tlObject)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localCode")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("")
                .setHeaderStack("{\"id\":\"value\"}")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setPartitionGroup(PARTITION_GROUP_NAME)
                .setTargetApplication(targetApp)
                .build();
        ArgumentCaptor<KafkaOutboundMessageWrapper> kafkaWrapperCaptor =
                ArgumentCaptor.forClass(KafkaOutboundMessageWrapper.class);

        spiedMessageClientRx.timerPublishFact(factHolder)
                .test()
                .awaitCount(1);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(kafkaWrapperCaptor.capture());
        verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
        assertTrue(s3MessageCaptor.getValue().isBypassS3());
        verify(adapter).createKafkaMessage(anyString(), any(MPFPayloadBase.class), isNull(), eq(targetApp));
        verify(mpfs3Helper).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        assertEquals(PARTITION_GROUP_NAME, kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getPartitionKey());
    }

    @Test
    public void timerPublishFactSameMPIDSuccessTest() {
        String messageProcessingId = "mpID123";
        ArgumentCaptor<MPFPayloadBase> messageToUploadCaptor = ArgumentCaptor.forClass(MPFPayloadBase.class);
        TLObject tlObject = new HelloRequest();
        TimerFactHolder factHolder = new TimerFactHolder.Builder()
                .setMessageClient(messageClientRx)
                .setMessageType(FACT_MESSAGE_TYPE)
                .setPayload(tlObject)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localCode")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("")
                .setHeaderStack("{\"id\":\"value\"}")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setMessageKey("mpf-system/61/dataspace=default/ownerid=00000000-0000-0000-0000-000000000000/" + messageProcessingId)
                .build();

        spiedMessageClientRx.timerPublishFact(factHolder)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter).uploadMessageToS3(messageToUploadCaptor.capture());

        assertEquals(((Message) messageToUploadCaptor.getValue()).getMessageProcessingId(), messageProcessingId);

        verify(mpfs3Helper).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void timerPublishFactNullDestinationRegionTest() {
        TLObject tlObject = new HelloRequest();
        TimerFactHolder factHolder = new TimerFactHolder.Builder<>()
                .setMessageClient(messageClientRx)
                .setMessageType(FACT_MESSAGE_TYPE)
                .setPayload(tlObject)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localCode")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("")
                .setHeaderStack("{\"id\":\"value\"}")
                .setDestinationRegion(null)
                .build();

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishFact(factHolder)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                messageCaptor.capture());
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));

        Message processedMessage = messageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, processedMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, processedMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, processedMessage.getOriginatingTLRegion());
    }

    @Test
    public void timerPublishFactMultiRegionSuccessTest() {
        TLObject tlObject = new HelloRequest();
        TimerFactHolder factHolder = new TimerFactHolder.Builder<>()
                .setMessageClient(messageClientRx)
                .setMessageType(FACT_MESSAGE_TYPE)
                .setPayload(tlObject)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localCode")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("")
                .setHeaderStack("{\"id\":\"value\"}")
                .setDestinationRegion(OTHER_REGION)
                .build();

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishFact(factHolder)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                messageCaptor.capture());
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));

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

        TimerFactHolder.Builder<?> factBuilder = new TimerFactHolder.Builder<>();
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

        TimerFactHolder.Builder<?> factBuilder2 = new TimerFactHolder.Builder<>();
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
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage).build();
        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .andThen(spiedMessageClientRx.timerPublishFact(factBuilder.build()))
                .andThen(spiedMessageClientRx.timerPublishFact(factBuilder2.build()))
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(3)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(3)).uploadMessageToS3(messageCaptor.capture());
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
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage).build();
        ArgumentCaptor<Message> outgoingMessageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        ArgumentCaptor<KafkaOutboundMessageWrapper> kafkaWrapperCaptor =
                ArgumentCaptor.forClass(KafkaOutboundMessageWrapper.class);
        assertEquals(parentMessage.getS3Details().getChildList().size(), 1);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(kafkaWrapperCaptor.capture());
        verify(adapter, times(1)).uploadMessageToS3(outgoingMessageCaptor.capture());
        verify(adapter).createKafkaMessage(anyString(), any(MPFPayloadBase.class), isNull(), isNull());
        Message outgoingMessage = outgoingMessageCaptor.getValue();
        assertEquals(outgoingMessage.getS3MessageKey(),
                MPFS3Helper.generateStaticS3KeyForV2Message(outgoingMessage.getMessageProcessingId(),
                        requestHolder.getOwnerId(), outgoingMessage.getMessageProcessingStartedTime(),
                        outgoingMessage.getContext().getHeaders().getDataspace()));
        assertEquals(PARTITION_GROUP_NAME, outgoingMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, outgoingMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertTrue(outgoingMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARENT_PARTITION_GROUP_NAME, outgoingMessage.getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, outgoingMessage.getPartitionGroupConfiguration().getResponsePartitionKey());

        assertEquals(PARTITION_GROUP_NAME, kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getPartitionKey());
        assertTrue(kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARENT_PARTITION_GROUP_NAME, kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, kafkaWrapperCaptor.getValue().getPartitionGroupConfiguration().getResponsePartitionKey());
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void timerPublishRequestNullRegionSuccessTest() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage, null).build();
        ArgumentCaptor<Message> outgoingMessageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);

        assertEquals(parentMessage.getS3Details().getChildList().size(), 1);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                outgoingMessageCaptor.capture());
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
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void timerPublishRequestMultiRegionSuccessTest() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage, OTHER_REGION).build();
        ArgumentCaptor<Message> outgoingMessageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);

        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                outgoingMessageCaptor.capture());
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
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void timerPublishRequestSuccessTest_outboundRequest() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        String multiRegionMessage = Json.encode(createMockActivityMultiRegionResponseMessage(contextLogger,
                Guid.type1()));
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage)
                .setMessageType(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE)
                .setMessageService(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE)
                .setPayload(new ForwardingOutboundMpfMessageV1()
                .withData(new Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withAppS3Message(multiRegionMessage)))
                .build();
        ArgumentCaptor<Message> outgoingMessageCaptor = ArgumentCaptor.forClass(Message.class);

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfs3Helper, never()).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                outgoingMessageCaptor.capture());
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        assertEquals(PARTITION_GROUP_NAME, outgoingMessageCaptor.getValue().getPartitionGroupConfiguration().getPartitionGroupName());
        ForwardingOutboundMpfMessageV1 capturedOutgoingPayload =
                decodeOutboundPayload(outgoingMessageCaptor.getValue().getPayload());
        assertEquals(OTHER_REGION, capturedOutgoingPayload.getData().getDestinationTLRegion());
        assertEquals(multiRegionMessage, capturedOutgoingPayload.getData().getAppS3Message());
    }

    @Test
    public void timerPublishRequestSuccessTest_stackWithAdditionalFields() {
        Message parentMessage = createMockDeciderMessage(contextLogger);

        JsonArray jsonStack = JsonArray.fromJson(createStack(parentMessage)).get();
        jsonStack.getJsonObject(0).put("additionalKey", "additionalValue");
        String stack = jsonStack.encode().get();

        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage).setStack(stack).build();

        ArgumentCaptor<Message> updatedMessage = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), anyString()))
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
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                any(MPFPayloadBase.class));
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
    }

    @Test
    public void timerPublishRequestSuccessTest_emptyStack() {
        TLObject tlObject = new HelloRequest();
        TimerRequestHolder requestHolder = new TimerRequestHolder.Builder()
                .setMessageClient(messageClientRx)
                .setMessageService(DECIDER_MESSAGE_SERVICE)
                .setMessageType(DECIDER_MESSAGE_TYPE)
                .setPayload(tlObject)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateRequestOVERWRITE")
                .setLocalizationCode("localCode")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(Json.encode(List.of()))
                .setHeaderStack("{\"id\":\"value\"}")
                .setMaxRetryCount(3)
                .setCurrentRetryCount(1)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
    }

    @Test
    public void timerPublishRequestSuccessTest_getParentFailure() {
        Message parentMessage = createMockDeciderMessage(contextLogger);
        TimerRequestHolder requestHolder = mockTimerRequestHolder(parentMessage).build();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), anyString(),
                any(ContextLogger.class)))
                .thenReturn(Single.error(new DecodeException("Failed to decode message from s3")));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        spiedMessageClientRx.timerPublishRequest(requestHolder)
                .doOnComplete(() -> System.out.println("publish request succeeded."))
                .doOnError(e -> System.out.println("publish request error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(
                any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
    }

    /**
     * Create and return a mock timer request holder where the caller of the request is the given parent message with
     * mocked s3 writes and reads for handling the child list of the request message.
     *
     * @param parentMessage Parent decider message of the mock request being published by the timer.
     * @return a mock timer request holder with the given parent message
     */
    private TimerRequestHolder.Builder mockTimerRequestHolder(Message parentMessage) {
        return mockTimerRequestHolder(parentMessage, CURRENT_TL_REGION);
    }

    private TimerRequestHolder.Builder mockTimerRequestHolder(Message parentMessage, String region) {
        TLObject tlObject = new HelloRequest();
        String stack = createStack(parentMessage);

        // Mock the fetching of parent message from child message stack.
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class))).thenReturn(Single.just(parentMessage));

        return new TimerRequestHolder.Builder()
                .setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                        .withPartitionKey(PARTITION_KEY)
                        .withFailOnInvalidPartitionGroup(true)
                        .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                        .withResponsePartitionKey(PARENT_PARTITION_KEY))
                .setMessageClient(messageClientRx)
                .setMessageService(DECIDER_MESSAGE_SERVICE)
                .setMessageType(DECIDER_MESSAGE_TYPE)
                .setPayload(tlObject)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateRequestOVERWRITE")
                .setLocalizationCode("localCode")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(stack)
                .setHeaderStack("{\"id\":\"value\"}")
                .setMaxRetryCount(3)
                .setCurrentRetryCount(1)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setDestinationRegion(region);
    }

    private static String createStack(Message parentMessage) {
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
        return Json.encode(List.of(stack));
    }

    @Test
    public void cancelMessageTimerSuccessTest() {
        doReturn(Single.just(new MessageServiceManagerCancelMessageTimerResponseV1())).when(eventClient)
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), eq(MessageServiceManagerCancelMessageTimerResponseV1.class));

        spiedMessageClientRx.cancelMessageTimer("TimerToCancel")
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .assertResult();
        verify(eventClient, times(1))
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), eq(MessageServiceManagerCancelMessageTimerResponseV1.class));
    }

    @Test
    public void cancelMessageTimerErrorTest() {
        doReturn(Single.error(new NotFoundException("Endpoint not found or something"))).when(eventClient)
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), eq(MessageServiceManagerCancelMessageTimerResponseV1.class));

        spiedMessageClientRx.cancelMessageTimer("TimerToCancel")
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .assertError(NotFoundException.class);
        verify(eventClient, times(1))
                .send(anyString(), anyString(), any(MessageServiceManagerCancelMessageTimerV1.class), eq(MessageServiceManagerCancelMessageTimerResponseV1.class));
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
        when(adapter.uploadMessageToS3(any(MPFPayloadBase.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailure(error -> AWS_SERVICE_EXCEPTION.equals(error.getMessage()));

        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishFactKafkaTransactionV2FailureTest() {
        TLObject tlObject = new HelloRequest();
        Mockito.when(mpfKafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        spiedMessageClientRx.publishFact(FACT_MESSAGE_TYPE, tlObject)
                .doOnComplete(() -> System.out.println("publish fact succeeded."))
                .doOnError(e -> System.out.println("publish fact error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailure(error -> KAFKA_ERROR_THROWN.equals(error.getMessage()));

        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestS3FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(adapter.uploadMessageToS3(any(MPFPayloadBase.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .doOnComplete(() -> System.out.println("start message processing succeeded."))
                .doOnError(e -> System.out.println("start message processing error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailure(error -> AWS_SERVICE_EXCEPTION.equals(error.getMessage()));

        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestKafkaTransactionFailureTest() {
        TLObject tlObject = new HelloRequest();
        Mockito.when(mpfKafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        spiedMessageClientRx.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .doOnComplete(() -> System.out.println("start message processing succeeded."))
                .doOnError(e -> System.out.println("start message processing error encountered: " + e))
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailure(error -> KAFKA_ERROR_THROWN.equals(error.getMessage()));

        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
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
                .assertFailure(error -> "Start Processing is no longer implemented".equals(error.getMessage()));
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
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        methodUnderTest
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailureAndMessage(MPFBadRequestException.class, INVALID_PRESIGNED_URL_ERROR_MESSAGE);

        verify(adapter, never()).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class), any(ContextLogger.class));
    }

    /**
     * Verifying that multi-region message was called in saveMPFMessageToS3, uploadMessageToS3, and createKafkaMessage methods
     * Verify that pre-signed urls are copied for the multi-region message
     * And capturing messages needed for assertions in other assertion methods
     */
    private void verifyMultiRegionMessage() {
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(savedMessageCaptor.capture(), anyString());
        savedInnerMessage = savedMessageCaptor.getValue();

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                nullable(MPFKafkaConfig.class), nullable(String.class));
        capturedKafkaMessage = kafkaMessageCaptor.getValue();

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        savedOutboundMessage = s3MessageCaptor.getValue();

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
    }
}
