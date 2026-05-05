/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerresponsev1.MessageServiceManagerCancelMessageTimerResponseV1;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerv1.MessageServiceManagerCancelMessageTimerV1;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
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
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.reactivex.core.Vertx;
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
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PRESIGNED_URL_PAYLOAD_SCHEMA_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INVALID_DESTINATION_REGION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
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
@PrepareForTest({MessageClientBase.class, MPFKafkaProducer.class, Producer.class,
        JsonSchemaManager.class, Schedulers.class, MessageAdapterV2Impl.class})
public class MessageClientImplTest extends MPFTestBaseHelper {

    private static ContextLogger contextLogger;
    private static MPFS3Helper mpfs3Helper;
    private static MessageAdapterV2Impl adapter;
    private static MessageClientImpl spiedMessageClient;
    private static EventClient eventClient;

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
        var verticleMessenger = new VerticleMessenger(VERTX, moduleContext, contextLogger);
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        mpfs3Helper = mock(MPFS3Helper.class);

        when(mpfs3Helper.saveMPFMessageToS3(any(Message.class), anyString()))
                .thenAnswer(invocation -> Single.just(((Message) invocation.getArgument(0)).getS3MessageKey()));
        when(mpfs3Helper.saveMPFMessageToTransferS3(any(Message.class)))
                .thenAnswer(invocation -> Single.just(((Message) invocation.getArgument(0)).getS3MessageKey()));
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());

        whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);

        Producer<Object, String> producer = mock(Producer.class);
        doNothing().when(producer).sendOffsetsToTransaction(any(Map.class), anyString());

        io.vertx.kafka.client.producer.KafkaProducer<Object, String> kafkaProducerDelegate = mock(io.vertx.kafka.client.producer.KafkaProducer.class);
        when(kafkaProducerDelegate.unwrap()).thenReturn(producer);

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
        when(adapter.createKafkaMessage(anyString(), any(Message.class), any(), isNull()))
                .thenReturn(Single.just(KafkaOutboundMessageWrapper.builder()
                        .withTopicName("topic_name")
                        .withKafkaMessageJson("payload_json")
                        .withMessageType("message_type")
                        .withPauseDuration(0)
                        .withCallingAppName("")
                        .withTotalMessageSize(0)
                        .withMessageSizeBucket("")
                        .build()));
        whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(adapter);
        mockStatic(MessageAdapterV2Impl.class);
        when(MessageAdapterV2Impl.createUploadMessageAdapter(any(MPFS3Helper.class), any(ModuleContext.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class), any(TLContext.class))).thenReturn(Single.just(adapter));

        TransportClient clients = mock(TransportClient.class);
        eventClient = mock(EventClient.class);
        DnpContext context = mock(DnpContext.class);

        initGetModelObjectTreeMock("src/test/resources/data/mpf/messageclient/getModeledObjectTree.json",
                eventClient);
        doReturn(clients).when(context).transport();
        doReturn(eventClient).when(clients).events();
        doReturn(contextLogger).when(context).log();

        Vertx vertx = mock(Vertx.class);
        VertxTracer<TraceMessageOperationInformation, TLOperation> mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);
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
    public void publishV2FactSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, tlObject);

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishV1FactFailureTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClient.publishFact(FACT_V1_MESSAGE_TYPE, tlObject)
                .toSingle().test()
                .assertError(IllegalArgumentException.class);

        verify(adapter, times(0)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void startProcessingFailureTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClient.startProcessing(DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE).toSingle()
                .test()
                .assertError(NotImplementedException.class);

        verify(adapter, times(0)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void startProcessingMRFailureTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClient.startProcessing(DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE, "tlRegion")
                .toSingle()
                .test()
                .assertError(NotImplementedException.class);

        verify(adapter, times(0)).uploadMessageToS3(any(MPFPayloadBase.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishV2FactPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class))).thenReturn(Completable.complete());
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject);

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void publishV2FactPresignedUrlFailureTest() {
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        presignedUrlFailureTest(spiedMessageClient.publishFact(FACT_MESSAGE_TYPE_PRESIGNED_URL,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl")));
    }

    @Test
    public void publishV2FactWithMessageOptionsSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "testPnwId";
        String businessObject = "{\"test\":\"factBusinessObject\"}";
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, tlObject,
                new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                        .withProcessNetworkId(pnwId)
                        .withBusinessObject(businessObject))
                        .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                .withPartitionGroupName(PARTITION_GROUP_NAME)
                                .withFailOnInvalidPartitionGroup(true)
                                .withPartitionKey(PARTITION_KEY)));

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(pnwId, outgoingMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(businessObject, outgoingMessage.getContext().getHeaders().getBusinessObject());
        assertTrue(outgoingMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARTITION_GROUP_NAME, outgoingMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, outgoingMessage.getPartitionGroupConfiguration().getPartitionKey());
        verify(adapter, times(1)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void publishV2MultiRegionFactWithMessageOptionsSuccessTest() {
        String pnwId = "testPnwId";
        String businessObject = "{\"test\":\"multiRegionFactBusinessObject\"}";
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, new HelloRequest(),
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId)
                                        .withBusinessObject(businessObject))
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)));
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
        assertFalse(savedInnerMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertNull(savedInnerMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertEquals(PARTITION_GROUP_NAME, savedInnerMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(savedOutboundMessage.getPartitionGroupConfiguration());
    }

    @Test
    public void publishV2MultiRegionFactLargeMessageSuccessTest() {
        String pnwId = "testPnwId";
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload().withId("a".repeat(MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)),
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId)));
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
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE,
                        new MPFBaseUtil.MessagePayload(),
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId)));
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
        spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, new MPFBaseUtil.MessagePayload(),
                        new AdminMessageOptions().withDestinationRegion(CURRENT_TL_REGION));
        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, outgoingMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getOriginatingTLRegion());
    }

    @Test
    public void publishV2FactWithInvalidDestinationRegionTest() {
        try {
            spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, new MPFBaseUtil.MessagePayload(),
                    new AdminMessageOptions().withDestinationRegion(CURRENT_AWS_REGION))
                    .orElseThrow(e -> e);
            fail("Error scenario did not produce an error");
        } catch (MPFIllegalArgumentException exception) {
            assertEquals(String.format(INVALID_DESTINATION_REGION, CURRENT_AWS_REGION), exception.getMessage());
        } catch (Throwable throwable) {
            fail("Error scenario produced different error than expected. Error has message " + throwable.getMessage());
        }
        Mockito.verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture());
    }

    @Test
    public void sendRequestSuccessTest() {
        TLObject tlObject = new HelloRequest();
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject);

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
        ArgumentCaptor<java.util.List<String>> presignedUrlsCaptor = ArgumentCaptor.forClass(java.util.List.class);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(), any(Message.class),
                any(ContextLogger.class))).thenReturn(Completable.complete());
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE_PRESIGNED_URL, DECIDER_MESSAGE_SERVICE, tlObject);

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(presignedUrlsCaptor.capture(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void sendRequestPresignedUrlFailureTest() {
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        presignedUrlFailureTest(spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE_PRESIGNED_URL, DECIDER_MESSAGE_SERVICE,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl")));
    }

    @Test
    public void sendRequestWithMessageOptionsSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "pnwId";
        String businessObject = "{\"test\":\"requestBusinessObject\"}";
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject,
                new MessageOptions().withRetrialConfiguration(new MessageRetrialConfiguration().withMaxRetryCount(2).withParkBackOffInSeconds(10))
                        .withHeadersOverride(new EventClientRx.HeadersOverride()
                                .withProcessNetworkId(pnwId)
                                .withBusinessObject(businessObject))
                        .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                .withPartitionGroupName(PARTITION_GROUP_NAME)
                                .withFailOnInvalidPartitionGroup(true)));
        Mockito.verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(2, outgoingMessage.getRetrialConfiguration().getMaxRetryCount());
        assertEquals(10, outgoingMessage.getRetrialConfiguration().getParkBackOffInSeconds());
        assertEquals(pnwId, outgoingMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(businessObject, outgoingMessage.getContext().getHeaders().getBusinessObject());
        assertTrue(outgoingMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARTITION_GROUP_NAME, outgoingMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void sendMultiRegionRequestWithMessageOptionsSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String pnwId = "testPnwId";
        String businessObject = "{\"test\":\"multiRegionRequestBusinessObject\"}";
        MessageRetrialConfiguration mockRetrialConfig =
                new MessageRetrialConfiguration().withMaxRetryCount(2).withParkBackOffInSeconds(10);
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject,
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withRetrialConfiguration(mockRetrialConfig)
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId)
                                        .withBusinessObject(businessObject))
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withFailOnInvalidPartitionGroup(false)
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withPartitionKey(PARTITION_KEY)));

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
        assertEquals(pnwId, savedInnerMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(pnwId, savedOutboundMessage.getContext().getHeaders().getProcessNetworkId());
        assertEquals(businessObject, savedInnerMessage.getContext().getHeaders().getBusinessObject());
        assertEquals(businessObject, savedOutboundMessage.getContext().getHeaders().getBusinessObject());
        assertFalse(savedInnerMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARTITION_GROUP_NAME, savedInnerMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, savedInnerMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertNull(savedOutboundMessage.getPartitionGroupConfiguration());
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
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject,
                        new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)
                                .withRetrialConfiguration(mockRetrialConfig)
                                .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId(pnwId)));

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
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, new HelloRequest(),
                        new AdminMessageOptions().withDestinationRegion(OTHER_REGION));

        verifyMultiRegionMessage();
        assertSuccessfulSendMultiRegionRequest(savedInnerMessage, capturedKafkaMessage, savedOutboundMessage);
        assertSuccessfulPublishMultiRegionEncodedMessage(savedInnerMessage, savedOutboundMessage);
        assertNull(savedInnerMessage.getOriginatingTLRegion());
        assertNull(savedOutboundMessage.getDestinationTLRegion());
        assertNull(savedOutboundMessage.getOriginatingTLRegion());
    }

    @Test
    public void sendSameRegionRequestTest() {
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, new HelloRequest(),
                        new AdminMessageOptions().withDestinationRegion(CURRENT_TL_REGION));

        Mockito.verify(adapter).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(DECIDER_MESSAGE_TYPE, outgoingMessage.getMessageType());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, outgoingMessage.getOriginatingTLRegion());
    }

    @Test
    public void sendRequestWithInvalidDestinationRegionTest() {
        try{
            spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE,
                            new MPFBaseUtil.MessagePayload(),
                            new AdminMessageOptions().withDestinationRegion(CURRENT_AWS_REGION))
                    .orElseThrow(e -> e);
            fail("Error scenario did not produce an error");
        } catch (MPFIllegalArgumentException exception) {
            assertEquals(String.format(INVALID_DESTINATION_REGION, CURRENT_AWS_REGION), exception.getMessage());
        } catch (Throwable throwable) {
            fail("Error scenario produced different error than expected. Error has message " + throwable.getMessage());
        }
        Mockito.verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture());
    }

    @Test
    public void submitMessageTimerSuccessTest() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClient.submitMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertNull(payload.getData().getRegion());
        assertFalse(payload.getData().getIsRecurring());
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
    }

    @Test
    public void submitMessageTimerMultiRegionSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String destinationRegion = "tl-eu-region";
        AdminMessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(destinationRegion);
        spiedMessageClient.submitMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000, messageOptions);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertEquals(destinationRegion, Json.decodeValue(payload.getData().getJsonBlob(), TimerJsonData.class).getDestinationRegion());
        assertFalse(payload.getData().getIsRecurring());
    }

    @Test
    public void submitMessageTimerMultiRegionInvalidRegionTest() {
        TLObject tlObject = new HelloRequest();
        String destinationRegion = "tl-alex-region";
        AdminMessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(destinationRegion);
        spiedMessageClient.submitMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000, messageOptions)
                        .toSingle().test()
                .assertError(MPFIllegalArgumentException.class);

        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(
                any(MPFPayloadBase.class));
    }

    @Test
    public void submitMessageTimerPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        spiedMessageClient.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject, 5000);

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME),
                any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void submitMessageTimerPresignedUrlFailureTest() {
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        presignedUrlFailureTest(spiedMessageClient.submitMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL,
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl"), 5000));
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Days() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                3, TimeUnit.DAYS);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertNull(payload.getData().getRegion());
        assertTrue(payload.getData().getIsRecurring());
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Hours() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                3, TimeUnit.HOURS);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest_Minutes() {
        TLObject tlObject = new HelloRequest();

        spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                3, TimeUnit.MINUTES);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(any(MPFPayloadBase.class));
    }


    @Test
    public void submitRecurringMessageTimerPresignedUrlSuccessTest() {
        PresignedUrlTestClass tlObject = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        spiedMessageClient.submitRecurringMessageTimer("TimerName", FACT_MESSAGE_TYPE_PRESIGNED_URL, tlObject, 5000,
                3, TimeUnit.MINUTES);

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void submitRecurringMessageTimerMultiRegionSuccessTest() {
        TLObject tlObject = new HelloRequest();
        String destinationRegion = "tl-eu-region";
        AdminMessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(destinationRegion);
        spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                3, TimeUnit.DAYS, messageOptions);

        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(outgoingMessage.getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertEquals(destinationRegion, Json.decodeValue(payload.getData().getJsonBlob(), TimerJsonData.class).getDestinationRegion());
        assertTrue(payload.getData().getIsRecurring());
    }

    @Test
    public void submitRecurringMessageTimerMultiRegionInvalidRegionTest() {
        TLObject tlObject = new HelloRequest();
        String destinationRegion = "tl-mpf-region";
        AdminMessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(destinationRegion);
        spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                3, TimeUnit.DAYS, messageOptions)
                .toSingle().test()
                .assertError(MPFIllegalArgumentException.class);

        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(
                s3MessageCaptor.capture());
    }

    @Test
    public void submitRecurringMessageTimerPresignedUrlFailureTest() {
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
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
    public void publishFactS3V2FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(adapter.uploadMessageToS3(any(Message.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        try {
            spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, tlObject)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(AWS_SERVICE_EXCEPTION, throwable.getMessage());
        }

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void publishFactKafkaV2FailureTest() {
        TLObject tlObject = new HelloRequest();
        Mockito.when(mpfKafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        try {
            spiedMessageClient.publishFact(FACT_MESSAGE_TYPE, tlObject)
                    .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(KAFKA_ERROR_THROWN, throwable.getMessage());
        }

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestS3FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(adapter.uploadMessageToS3(any(Message.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        try {
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .orElseThrow(e -> e);

            fail("Error scenario did not produce an error.");
        } catch (Throwable throwable) {
            assertEquals(AWS_SERVICE_EXCEPTION, throwable.getMessage());
        }

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(0)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void sendRequestKafkaTransactionFailureTest() {
        TLObject tlObject = new HelloRequest();
        Mockito.when(mpfKafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        try {
        spiedMessageClient.sendRequest(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, tlObject)
                .orElseThrow(e -> e);

        fail("Error scenario did not produce an error.");
    } catch (Throwable throwable) {
        assertEquals(KAFKA_ERROR_THROWN, throwable.getMessage());
    }

        verify(adapter, times(1)).uploadMessageToS3(any(Message.class));
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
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
    public void getMpfVersionVTest() {
        when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class))).thenReturn(false);
        assertEquals(MPFVersion.V2, spiedMessageClient.getMpfVersion());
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
                nullable(MPFKafkaConfig.class), isNull());
        capturedKafkaMessage = kafkaMessageCaptor.getValue();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        savedOutboundMessage = s3MessageCaptor.getValue();

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
    }
}
