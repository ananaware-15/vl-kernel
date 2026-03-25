/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport;

import com.fasterxml.jackson.core.type.TypeReference;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClient;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientConfig;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientProvider;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientRegistry;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageRequestDetail;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageS3Detail;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev5.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder;
import com.tracelink.dnp.sdk.mpf.utils.EventClientHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.Context;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.json.Json;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Assert;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.ACTIVITY_REQUEST;
import static com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder.MESSAGE_STATE_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EVENT_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_V1_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MESSAGE_PROCESSING_STARTED_TIME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PROCESSING_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TWR_TEST_JSON;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockErrorMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockMultiRegionResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNotificationMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockParentDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundAppS3Message;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getTransactionObjectId;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.MULTIREGION_PROCESSOR_MESSAGE_COUNT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_CLASS_MISSING;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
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
@PrepareForTest({MPFS3Helper.class, JsonSchemaManager.class, MessageAdapterV2Impl.class, MessageClientBase.class,
        MPFPayloadScanner.class, MPFKafkaProducer.class, RedisClientHolder.class, TLMemcachedClientRegistry.class})
public class MessageClientBaseTest extends MPFTestBaseHelper {
    private MessageClientBase spiedMessageClientBase;
    private MPFS3Helper mpfs3Helper;
    private MessageAdapterV2Impl adapter;
    private EventClientRx eventClientRx;
    private ContextLogger contextLogger;
    private Message parentMessage;
    private Message savedInnerMessage;
    private Message capturedKafkaMessage;
    private Message savedOutboundMessage;
    private static int multiRegionMessageCount = 0;
    private static final String INVALID_PRESIGNED_URL_ERROR_MESSAGE = "Failed to copy presigned url for payload";
    private TLMemcachedClient memcachedClient;
    Vertx vertx = mock(Vertx.class);
    VertxTracer<ProcessMessageOperationInformation, TLOperation> mockedTracer = mock(VertxTracer.class);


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
        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));
        var verticleMessenger = new VerticleMessenger(VERTX, moduleContext, contextLogger);
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        init();
        eventClientRx = mock(EventClientRx.class);

        mpfs3Helper = mock(MPFS3Helper.class);

        when(mpfs3Helper.saveMPFMessageToS3(any(Message.class), anyString()))
                .thenReturn(Single.just("s3_id"));
        when(mpfs3Helper.saveMPFMessageToTransferS3(any(Message.class)))
                .thenAnswer(invocation -> Single.just("s3_key"));
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        parentMessage = createMockParentDeciderMessage(contextLogger, createMockActivityMessage(contextLogger), false);
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentMessage));

        mockStatic(MPFS3Helper.class);
        whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        when(MPFS3Helper.generateStaticS3KeyForV2Message(anyString(), anyString(), anyString(), anyString()))
                .thenCallRealMethod();
        when(MPFS3Helper.generateStaticNewS3KeyForV2Message(anyString(), anyString(), anyString()))
                .thenCallRealMethod();
        when(MPFS3Helper.generateStaticS3KeyForV2Message(anyString(), anyString(), anyLong(), anyString()))
                .thenCallRealMethod();
        when(MPFS3Helper.generateTransferS3KeyForV2Message(anyString(), anyString(), anyString(), anyString()))
                .thenCallRealMethod();
        when(MPFS3Helper.generateTransferS3KeyForV2Message(anyString(), anyString(), anyLong(), anyString()))
                .thenCallRealMethod();
        when(MPFS3Helper.getDateFromEpochTime(anyLong())).thenCallRealMethod();

        mpfKafkaProducer = mock(MPFKafkaProducer.class);
        when(mpfKafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        PowerMockito.mockStatic(MPFKafkaProducer.class);
        when(MPFKafkaProducer.getInstance()).thenReturn(mpfKafkaProducer);

        adapter = mock(MessageAdapterV2Impl.class);
        when(adapter.createKafkaMessage(anyString(), any(Message.class), nullable(MPFKafkaConfig.class), isNull()))
                .thenReturn(Single.just(KafkaOutboundMessageWrapper.builder()
                        .withTopicName("topic_name")
                        .withKafkaMessageJson("payload_json")
                        .withMessageType("message_type")
                        .withPauseDuration(0)
                        .withCallingAppName("anApp")
                        .withTotalMessageSize(1023L)
                        .withMessageSizeBucket("10.0 KB - 50.0 KB")
                        .build()));
        whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(adapter);

        mockStatic(MessageAdapterV2Impl.class);
        when(adapter.uploadMessageToS3(any(Message.class)))
                .thenAnswer(invocation -> Single.just(Pair.of("s3_id", invocation.getArgument(0))));
        when(MessageAdapterV2Impl.createUploadMessageAdapter(any(MPFS3Helper.class), any(ModuleContext.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class), any(TLContext.class))).thenReturn(Single.just(adapter));

        TransportClientRx clients = mock(TransportClientRx.class);

        DnpContextRx context = mock(DnpContextRx.class);
        when(context.log()).thenReturn(contextLogger);

        doReturn(clients).when(context).transport();
        doReturn(eventClientRx).when(clients).events();

        VertxInternal vertxInternal = mock(VertxInternal.class);

        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);

        HeadersInternalRequestHeaderV2 messageClientHeaders = createMockHeadersInternalRequestHeaderV2();
        MessageClientBase messageClientBase = new MessageClientRxImpl(contextLogger,
                messageClientHeaders,
                moduleContext,
                vertx,
                eventClientRx, contextReqs);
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

        memcachedClient = mock(TLMemcachedClient.class);
        when(memcachedClient.delete(anyString())).thenReturn(Single.just(true));
        TLMemcachedClientProvider provider = mock(TLMemcachedClientProvider.class);
        when(provider.getClient(any(TLMemcachedClientConfig.class))).thenReturn(Single.just(memcachedClient));
        mockStatic(TLMemcachedClientRegistry.class);
        when(TLMemcachedClientRegistry.getProvider()).thenReturn(provider);
    }

    @Test
    public void messageClientBaseInitUndeployedModuleTest() {
        ModuleCollection.removeAll(moduleContext);
        multiRegionMessageCount = 0;
        HeadersInternalRequestHeaderV2 messageClientHeaders = createMockHeadersInternalRequestHeaderV2();
        try {
            new MessageClientBase(contextLogger,
                    messageClientHeaders,
                    moduleContext,
                    vertx, contextReqs);
        } catch (Exception e) {
            Assert.fail(String.format("Failed to initialize MessageClientBase: %s", e.getMessage()));
        }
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
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        verify(mpfs3Helper, never()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        assertEquals(EVENT_ID, s3MessageCaptor.getValue().getParentProcessingId());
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
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        verify(mpfs3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        assertEquals(EVENT_ID, s3MessageCaptor.getValue().getParentProcessingId());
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
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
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
        assertSuccessfulPublishMultiRegionMessageFile(savedOutboundMessage);
    }

    @Test
    public void timerPublishRequestTest() {
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(DECIDER_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(stackJson)
                .setHeaderStack("null")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setParentProcessingId(PARENT_PROCESSING_ID)
                .setMessageProcessingStartedTime(MESSAGE_PROCESSING_STARTED_TIME)
                .setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                        .withPartitionKey(PARTITION_KEY)
                        .withFailOnInvalidPartitionGroup(true)
                        .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                        .withResponsePartitionKey(PARENT_PARTITION_KEY))
                .setMessageError(new MessageError()
                        .withErrorMessage(EXPECTED_ERROR_MESSAGE)
                        .withIsRetryableError(true))
                .build();

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());
        assertEquals(MESSAGE_PROCESSING_STARTED_TIME, capturedMessage.getMessageProcessingStartedTime());
        assertNotEquals(capturedMessage.getMessagePublishedTime(), capturedMessage.getMessageProcessingStartedTime());
        assertEquals(PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, capturedMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertTrue(capturedMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARENT_PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, capturedMessage.getPartitionGroupConfiguration().getResponsePartitionKey());
        assertEquals(EXPECTED_ERROR_MESSAGE, capturedMessage.getMessageError().getErrorMessage());
        assertTrue(capturedMessage.getMessageError().isRetryableError());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());
        assertEquals(PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, capturedMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertTrue(capturedMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARENT_PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, capturedMessage.getPartitionGroupConfiguration().getResponsePartitionKey());
        assertEquals(EXPECTED_ERROR_MESSAGE, capturedMessage.getMessageError().getErrorMessage());
        assertTrue(capturedMessage.getMessageError().isRetryableError());

        verify(mpfs3Helper).saveMPFMessageToS3(any(), anyString());
    }

    @Test
    public void timerPublishRequestTestNullHeaderStack() {
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(DECIDER_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(stackJson)
                .setHeaderStack(null)
                .setDestinationRegion(CURRENT_TL_REGION)
                .setParentProcessingId(PARENT_PROCESSING_ID)
                .setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                        .withPartitionKey(PARTITION_KEY)
                        .withFailOnInvalidPartitionGroup(true)
                        .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                        .withResponsePartitionKey(PARENT_PARTITION_KEY))
                .setMessageError(new MessageError()
                        .withErrorMessage(EXPECTED_ERROR_MESSAGE)
                        .withIsRetryableError(true))
                .build();

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());
        assertEquals(capturedMessage.getMessagePublishedTime(), capturedMessage.getMessageProcessingStartedTime());
        assertEquals(PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, capturedMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertTrue(capturedMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARENT_PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, capturedMessage.getPartitionGroupConfiguration().getResponsePartitionKey());
        assertEquals(EXPECTED_ERROR_MESSAGE, capturedMessage.getMessageError().getErrorMessage());
        assertTrue(capturedMessage.getMessageError().isRetryableError());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());
        assertEquals(PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, capturedMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertTrue(capturedMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertEquals(PARENT_PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertEquals(PARENT_PARTITION_KEY, capturedMessage.getPartitionGroupConfiguration().getResponsePartitionKey());
        assertEquals(EXPECTED_ERROR_MESSAGE, capturedMessage.getMessageError().getErrorMessage());
        assertTrue(capturedMessage.getMessageError().isRetryableError());

        verify(mpfs3Helper).saveMPFMessageToS3(any(), anyString());
    }


    @Test
    public void timerPublishRequestLegacyPartitionGroupTest() {
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(DECIDER_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(stackJson)
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setParentProcessingId(PARENT_PROCESSING_ID)
                .setPartitionGroup(PARTITION_GROUP_NAME)
                .build();

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());
        assertEquals(PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(capturedMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertFalse(capturedMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertNull(capturedMessage.getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertNull(capturedMessage.getPartitionGroupConfiguration().getResponsePartitionKey());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());
        assertEquals(PARTITION_GROUP_NAME, capturedMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(capturedMessage.getPartitionGroupConfiguration().getPartitionKey());
        assertFalse(capturedMessage.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
        assertNull(capturedMessage.getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertNull(capturedMessage.getPartitionGroupConfiguration().getResponsePartitionKey());

        verify(mpfs3Helper).saveMPFMessageToS3(any(), anyString());
    }

    // Test to publishing a request from a timer which won't be completely stored in kafka
    @Test
    public void timerPublishLargeRequestTest() {
        when(adapter.createKafkaMessage(anyString(), any(Message.class), nullable(MPFKafkaConfig.class)))
                .thenAnswer(inv -> {
                    Message outgoingMessage = inv.getArgument(1);
                    assertFalse(outgoingMessage.getStack().isEmpty());
                    assertEquals(DECIDER_MESSAGE_TYPE, outgoingMessage.getStack().get(0).getMessageType());
                    assertEquals(PARENT_PROCESSING_ID, outgoingMessage.getParentProcessingId());
                    outgoingMessage.setPayload(null);
                    outgoingMessage.setS3Details(null);
                    outgoingMessage.setStack(null);
                    outgoingMessage.setRetrialConfiguration(null);
                    outgoingMessage.getContext().getHeaders().setStack(null);
                    outgoingMessage.getContext().getHeaders().getContext().setAuthzToken(null);
                    return Single.just(KafkaOutboundMessageWrapper.builder()
                            .withTopicName("topic_name")
                            .withKafkaMessageJson("payload_json")
                            .withMessageType("message_type")
                            .withPauseDuration(0)
                            .withCallingAppName("anApp")
                            .withTotalMessageSize(1023L)
                            .withMessageSizeBucket("10.0 KB - 50.0 KB")
                            .build());
                });
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(DECIDER_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(stackJson)
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setParentProcessingId(PARENT_PROCESSING_ID)
                .build();

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        Message capturedMessage = kafkaMessageCaptor.getValue();

        verify(mpfs3Helper).saveMPFMessageToS3(savedMessageCaptor.capture(), anyString());
        // 1 pre-existing child list entry in parentMessage
        assertEquals(parentMessage.getS3MessageKey(), savedMessageCaptor.getValue().getS3MessageKey());
        assertEquals(2, savedMessageCaptor.getValue().getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3MessageKey(),
                savedMessageCaptor.getValue().getS3Details().getChildList().get(1).getS3MessageKey());
        assertTrue(savedMessageCaptor.getValue().getS3Details().getHistory().isEmpty());
    }

    @Test
    public void timerPublishRequestInvalidTopicTest() {
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(DECIDER_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(stackJson)
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        when(adapter.createKafkaMessage(anyString(), any(), isNull(), isNull()))
                .thenReturn(Single.error(new KeyNotFoundException("MESSAGE_TOPICS_TABLE", "PRODUCT_INFORMATION_MANAGER:pimTopic")));

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(KeyNotFoundException.class, "Key not found [ MESSAGE_TOPICS_TABLE:"
                        + "PRODUCT_INFORMATION_MANAGER:pimTopic ]");

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());

        verify(mpfs3Helper, never()).getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class));
        verify(mpfs3Helper, never()).saveMPFMessageToS3(any(), anyString());
    }

    @Test
    public void timerPublishRequestTwrTest() {
        String transactionObjectId = getTransactionObjectId();
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(DECIDER_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(stackJson)
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setTransactionObjectId(transactionObjectId)
                .setParentProcessingId(PARENT_PROCESSING_ID)
                .build();

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertEquals(transactionObjectId, capturedMessage.getTransactionObjectId());
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());
    }

    @Test
    public void timerPublishRequestTestWithKey() {
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(DECIDER_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        String messageKey = MPFBaseUtil.createMockActivityMessage(contextLogger).getS3MessageKey();
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId2")
                .setStack(stackJson)
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setMessageKey(messageKey)
                .setParentProcessingId(PARENT_PROCESSING_ID)
                .build();

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(messageKey, capturedMessage.getS3MessageKey());
        String[] keySplit = messageKey.split("/");
        assertEquals(keySplit[keySplit.length - 1], capturedMessage.getMessageProcessingId());
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());
    }

    @Test
    public void timerPublishRequestMultiRegionTest() {
        MessageStackEntry messageStackEntry = new MessageStackEntry()
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageProcessingId("parent_id")
                .withMessageProcessingStartedTime(Instant.now().toEpochMilli())
                .withOwnerId("owner");
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(stackJson)
                .setHeaderStack("headerStack")
                .setDestinationRegion(OTHER_REGION)
                .setParentProcessingId(PARENT_PROCESSING_ID)
                .build();

        Message parent = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parent));

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(savedMessageCaptor.capture(), anyString());
        savedInnerMessage = savedMessageCaptor.getAllValues().get(0);

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                nullable(MPFKafkaConfig.class), isNull());
        capturedKafkaMessage = kafkaMessageCaptor.getValue();

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        savedOutboundMessage = s3MessageCaptor.getValue();

        Map<String, Object> expectedPayloadToUpdate = com.tracelink.dnp.utils.parser.Json.convertValue(
                MessageUtils.getPayloadToUpdateForOutgoingMessage(savedInnerMessage).blockingGet().getLeft(),
                new TypeReference<Map<String, Object>>() {
                }).get();

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                eq(expectedPayloadToUpdate), anyString(), any(Message.class), any(ContextLogger.class));
        incrementMultiRegionMessageCountAndValidateMetric();
        Message capturedParentMessage = savedMessageCaptor.getAllValues().get(1);
        assertFalse(savedOutboundMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, savedOutboundMessage.getStack().get(0).getMessageType());
        assertEquals(PARENT_PROCESSING_ID, savedOutboundMessage.getParentProcessingId());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        assertEquals(PARENT_PROCESSING_ID, savedInnerMessage.getParentProcessingId());

        assertFalse(savedInnerMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, savedInnerMessage.getStack().get(0).getMessageType());
        assertEquals(PARENT_PROCESSING_ID, savedInnerMessage.getParentProcessingId());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());

        assertEquals(1, capturedParentMessage.getS3Details().getChildList().size());
        assertEquals(savedInnerMessage.getS3MessageKey(), capturedParentMessage.getS3Details().getChildList().get(0).getS3MessageKey());
        assertEquals(1, capturedParentMessage.getS3Details().getHistory().size());
        assertEquals(savedOutboundMessage.getS3MessageKey(), capturedParentMessage.getS3Details().getHistory().get(0).getS3MessageKey());
    }

    @Test
    public void timerPublishRequestFactInStackTest() {
        MessageStackEntry messageStackEntry = new MessageStackEntry().withMessageType(FACT_MESSAGE_TYPE);
        String stackJson = Json.encode(List.of(messageStackEntry));
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setTlMessageFlowState(null)
                .setParkBackOffInSeconds(1000L)
                .setCurrentRetryCount(0)
                .setMaxRetryCount(100)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(stackJson)
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION).build();

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertTrue(capturedMessage.getStack().isEmpty());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertTrue(capturedMessage.getStack().isEmpty());
    }

    @Test
    public void timerPublishRequestEmptyStackTest() {
        TimerRequestHolder timerRequestHolder = new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(0)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("[]")
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        spiedMessageClientBase.timerPublishRequestBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertTrue(capturedMessage.getStack().isEmpty());
        assertTrue(capturedMessage.isSendNoResponse());

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertTrue(capturedMessage.getStack().isEmpty());
        assertTrue(capturedMessage.isSendNoResponse());
    }

    /**
     * Validate the case of timerPublishRequestOrResponse() being called with a response.  For the request case, the
     * method will simply delegate to the usual timerPublishRequest() logic.
     */
    @Test
    public void timerPublishRequestOrResponseTest_Response() {
        // Simulate the case where the original message is stored in S3
        Message originalMessage = new Message()
                .withMessageProcessingId("messageProcessingId")
                .withMessageProcessingStartedTime(1001)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ACTIVITY_RESPONSE)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withOriginatingTLRegion(OTHER_REGION)
                .withParentProcessingId(PARENT_PROCESSING_ID)
                .withS3Details(new MessageS3Detail().withRequestDetails(new MessageRequestDetail()
                        .withRequestMessageClass(ACTIVITY_REQUEST)
                        .withRequestMessageType("requestMessageType")
                        .withRequestMessageService("requestMessageService")));
        when(mpfs3Helper.getAndDecodeS3File("messageKey", contextLogger)).thenReturn(Single.just(originalMessage));

        PartitionGroupConfiguration pgConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_NAME)
                .withPartitionKey(PARTITION_KEY);
        // Create timer holder
        TimerRequestHolder timerRequestHolder = createTimerHolderBuilder()
                .setPartitionGroupConfiguration(pgConfig)
                .setMessageProcessingStartedTime(MESSAGE_PROCESSING_STARTED_TIME).build();

        // Call the test method
        spiedMessageClientBase.timerPublishRequestOrResponseBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();
        assertEquals(PARENT_PROCESSING_ID, capturedMessage.getParentProcessingId());

        // Verify captured message basic fields are copied over from the timer holder
        assertEquals(timerRequestHolder.getMessageType(), capturedMessage.getMessageType());
        assertEquals(timerRequestHolder.getMessageService(), capturedMessage.getMessageService());
        assertEquals(timerRequestHolder.getCurrentRetryCount().intValue(), capturedMessage.getCurrentRetryCount());
        assertEquals(pgConfig, timerRequestHolder.getPartitionGroupConfiguration());

        // MessageProcessingStartedTime is only applicable to request, so not copied over
        assertNotEquals(MESSAGE_PROCESSING_STARTED_TIME, capturedMessage.getMessageProcessingStartedTime());

        // Verify that some of the fields are copied over from original message
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(originalMessage.getS3Details(), capturedMessage.getS3Details());
        assertEquals(originalMessage.getMessageProcessingId(), capturedMessage.getMessageProcessingId());
        assertEquals(originalMessage.getMessageProcessingStartedTime(), capturedMessage.getMessageProcessingStartedTime());
        assertEquals(originalMessage.getOriginatingTLRegion(), capturedMessage.getOriginatingTLRegion());


        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
    }

    /**
     * Validate the case of timerPublishRequestOrResponse() being called with a response.  For the request case, the
     * method will simply delegate to the usual timerPublishRequest() logic.  This test validates a rare edge case:
     * where the original S3 message is actually a request because it has been simultaneously over-written by a
     * reprocessing request.  In this case, simply validate that we are capturing the correct originating region.
     */
    @Test
    public void timerPublishRequestOrResponse_ResponseButS3MessageIsRequest() {
        // Simulate the case where the original message is stored in S3
        Message originalMessage = new Message()
                .withMessageProcessingId("messageProcessingId")
                .withMessageProcessingStartedTime(1001)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ACTIVITY_REQUEST) // The only difference
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withOriginatingTLRegion(OTHER_REGION)
                .withS3Details(new MessageS3Detail().withRequestDetails(new MessageRequestDetail()
                        .withRequestMessageClass(ACTIVITY_REQUEST)
                        .withRequestMessageType("requestMessageType")
                        .withRequestMessageService("requestMessageService")));
        when(mpfs3Helper.getAndDecodeS3File("messageKey", contextLogger)).thenReturn(Single.just(originalMessage));

        // Create timer holder
        TimerRequestHolder timerRequestHolder = createTimerHolderBuilder().build();

        // Call the test method
        spiedMessageClientBase.timerPublishRequestOrResponseBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message capturedMessage = s3MessageCaptor.getValue();

        // Verify captured message basic fields are copied over from the timer holder
        assertEquals(timerRequestHolder.getMessageType(), capturedMessage.getMessageType());
        assertEquals(timerRequestHolder.getMessageService(), capturedMessage.getMessageService());
        assertEquals(timerRequestHolder.getCurrentRetryCount().intValue(), capturedMessage.getCurrentRetryCount());

        // Verify that some of the fields are copied over from original message
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
        assertEquals(originalMessage.getS3Details(), capturedMessage.getS3Details());
        assertEquals(originalMessage.getMessageProcessingId(), capturedMessage.getMessageProcessingId());
        assertEquals(originalMessage.getMessageProcessingStartedTime(), capturedMessage.getMessageProcessingStartedTime());
        assertEquals(originalMessage.getDestinationTLRegion(), capturedMessage.getOriginatingTLRegion()); // the only difference

        verify(adapter, times(1)).createKafkaMessage(anyString(), kafkaMessageCaptor.capture(),
                isNull(), isNull());
        capturedMessage = kafkaMessageCaptor.getValue();
        assertFalse(capturedMessage.getStack().isEmpty());
        assertEquals(DECIDER_MESSAGE_TYPE, capturedMessage.getStack().get(0).getMessageType());
    }


    /**
     * Validate the case of timerPublishRequestOrResponse() being called with a response.  For the request case, the
     * method will simply delegate to the usual timerPublishRequest() logic.  This test validates the case where
     * for some unforeseen reason, messageKey is not provided to download the originalMessage from S3.
     */
    @Test
    public void timerPublishRequestOrResponseTest_ResponseButNoMessageKey() {
        TimerRequestHolder timerRequestHolder = createTimerHolderBuilder()
                .setMessageKey(null)
                .build();

        spiedMessageClientBase.timerPublishRequestOrResponseBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertError(MPFIllegalArgumentException.class)
                .assertErrorMessage("messageKey cannot be null");
    }

    /**
     * Validate the case of timerPublishRequestOrResponse() being called with an error response.  Simply
     * verify that the lookup correctly adds the version suffix ":v1" in the case of a decider error message type
     * when looking up config. Also verify that message error is populated when sending created message.
     */
    @Test
    public void timerPublishRequestOrResponse_ErrorResponse() {
        Message originalMessage = new Message()
                .withMessageProcessingId("messageProcessingId")
                .withMessageProcessingStartedTime(1001)
                .withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ACTIVITY_REQUEST)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withOriginatingTLRegion(CURRENT_TL_REGION)
                .withS3Details(new MessageS3Detail());
        when(mpfs3Helper.getAndDecodeS3File("messageKey", contextLogger)).thenReturn(Single.just(originalMessage));

        TimerRequestHolder timerRequestHolder = createTimerHolderBuilder()
                .setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE)
                .build();
        doReturn(Completable.complete()).when(spiedMessageClientBase).sendKafkaMessage(any(Message.class), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));

        spiedMessageClientBase.timerPublishRequestOrResponseBase(timerRequestHolder)
                .test()
                .awaitCount(1)
                .assertResult();
        verify(mpfConfigRetriever, atLeastOnce()).getConfigForMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE + ":v1");
        verify(spiedMessageClientBase).timerPublishResponseBase(timerRequestHolder);

        verify(spiedMessageClientBase).sendKafkaMessage(s3MessageCaptor.capture(), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));
        Message replayedMessage = s3MessageCaptor.getValue();
        assertEquals(replayedMessage.getMessageError().getErrorMessage(), timerRequestHolder.getMessageError().getErrorMessage());
        assertTrue(replayedMessage.getMessageError().isRetryableError());

    }

    private static TimerRequestHolder.Builder createTimerHolderBuilder() {
        return new TimerRequestHolder.Builder()
                .setMaxRetryCount(100)
                .setCurrentRetryCount(1)
                .setParkBackOffInSeconds(1000L)
                .setTlMessageFlowState(null)
                .setMessageService(ACTIVITY_MESSAGE_SERVICE)
                .setMessageClient(null)
                .setMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .setPayload(new HelloRequest())
                .setAuthzToken("authz")
                .setLicensePlate("lp")
                .setLocalizationCode("lc")
                .setProcessNetworkId("procNetworkId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack(Json.encode(List.of(new MessageStackEntry().withMessageType(DECIDER_MESSAGE_TYPE))))
                .setHeaderStack("headerStack")
                .setDestinationRegion(CURRENT_TL_REGION)
                .setMessageKey("messageKey")
                .setParentProcessingId(PARENT_PROCESSING_ID)
                .setMessageError(new MessageError().withErrorMessage(EXPECTED_ERROR_MESSAGE)
                        .withIsRetryableError(true));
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

        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        savedOutboundMessage = s3MessageCaptor.getValue();

        Map<String, Object> expectedPayloadToUpdate = com.tracelink.dnp.utils.parser.Json.convertValue(
                MessageUtils.getPayloadToUpdateForOutgoingMessage(savedInnerMessage).blockingGet().getLeft(),
                new TypeReference<Map<String, Object>>() {
                }).get();

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                eq(expectedPayloadToUpdate), anyString(), any(Message.class), any(ContextLogger.class));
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
        assertEquals(EVENT_ID, savedInnerMessage.getParentProcessingId());

        assertEquals(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE, capturedKafkaMessage.getMessageType());

        assertEquals(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE, savedOutboundMessage.getMessageType());
        assertEquals(OTHER_REGION,
                decodeOutboundPayload(savedOutboundMessage.getPayload()).getData().getDestinationTLRegion());
        assertEquals(savedOutboundMessage.getMessageProcessingId(), capturedKafkaMessage.getMessageProcessingId());
        assertEquals(EVENT_ID, savedOutboundMessage.getParentProcessingId());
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
     * @param savedOutboundMessage Captured outbound message that gets saved to s3 by the adapter
     */
    public static void assertSuccessfulPublishMultiRegionMessageFile(Message savedOutboundMessage) {
        assertNotNull(decodeOutboundPayload(savedOutboundMessage.getPayload()).getData().getPresignedS3MessageFile());
        assertNull(decodeOutboundPayload(savedOutboundMessage.getPayload()).getData().getAppS3Message());
    }

    @Test
    public void publishV2MultiRegionFactPayloadNullTest() {
        spiedMessageClientBase.publishFactAdminBase(FACT_MESSAGE_TYPE, null, new AdminMessageOptions()
                        .withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, "messageType or payload is empty");
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
    }

    @Test
    public void publishV2MultiRegionFactInvalidMessageTypeTest() {
        spiedMessageClientBase.publishFactAdminBase(FACT_V1_MESSAGE_TYPE, new HelloRequest(), new AdminMessageOptions()
                        .withDestinationRegion(OTHER_REGION), eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(IllegalArgumentException.class,
                        String.format(MESSAGE_CLASS_MISSING, FACT_V1_MESSAGE_TYPE));
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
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
                nullable(MPFKafkaConfig.class), isNull());
        Message capturedKafkaMessage = kafkaMessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, capturedKafkaMessage.getMessageType());

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message savedOutgoingFactMessage = s3MessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, savedOutgoingFactMessage.getMessageType());
        Map<String, Object> expectedPayloadToUpdate = com.tracelink.dnp.utils.parser.Json.convertValue(
                MessageUtils.getPayloadToUpdateForOutgoingMessage(savedOutgoingFactMessage).blockingGet().getLeft(),
                new TypeReference<Map<String, Object>>() {
                }).get();

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                eq(expectedPayloadToUpdate), anyString(), any(Message.class),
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
                nullable(MPFKafkaConfig.class), isNull());
        Message capturedKafkaMessage = kafkaMessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, capturedKafkaMessage.getMessageType());

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message savedOutboundFactMessage = s3MessageCaptor.getValue();
        assertEquals(FACT_MESSAGE_TYPE, savedOutboundFactMessage.getMessageType());

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class),
                any(ContextLogger.class));
    }

    @Test
    public void publishV2AdminFactNullMessageOptionsTest() {
        spiedMessageClientBase.publishFactAdminBase(FACT_MESSAGE_TYPE, new HelloRequest(), null, eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, "messageOptions cannot be null");
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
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
        assertSuccessfulPublishMultiRegionMessageFile(savedOutboundMessage);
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
                .assertFailureAndMessage(MPFIllegalArgumentException.class, "payload on outgoing request is empty");
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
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
                nullable(MPFKafkaConfig.class), isNull());
        Message capturedKafkaMessage = kafkaMessageCaptor.getValue();
        assertEquals(DECIDER_MESSAGE_TYPE, capturedKafkaMessage.getMessageType());
        assertEquals(DECIDER_MESSAGE_SERVICE, capturedKafkaMessage.getMessageService());

        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message savedOutboundRequestMessage = s3MessageCaptor.getValue();
        assertEquals(DECIDER_MESSAGE_TYPE, savedOutboundRequestMessage.getMessageType());
        assertEquals(DECIDER_MESSAGE_SERVICE, savedOutboundRequestMessage.getMessageService());
        assertEquals(savedOutboundRequestMessage.getMessageProcessingId(), capturedKafkaMessage.getMessageProcessingId());

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class),
                any(ContextLogger.class));
    }

    @Test
    public void sendAdminRequestNullMessageOptionsTest() {
        spiedMessageClientBase.sendRequestAdminBase(DECIDER_MESSAGE_TYPE, DECIDER_MESSAGE_SERVICE, new HelloRequest(),
                        null, eventClientRx)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, "messageOptions cannot be null");
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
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
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfs3Helper, never()).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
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
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        // totalMessageSize increases are mocked out, so should otherwise be 0.
        assertEquals(message.withTotalMessageSize(0), outgoingMessage);
    }

    @Test
    public void sendMessage_errorResponseWithPresignedUrls() {
        String newPresignedUrlValue = "presignedUrl";
        PresignedUrlTestClass presignedUrlPayload =
                MPFBaseUtil.createMockTlObjectWithPresignedUrls(newPresignedUrlValue);
        String encodedPresignedUrlPayload = Json.encode(presignedUrlPayload);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(),
                        anyMap(), anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        int numNestedErrorPayloads = 3;
        Message message = createMockErrorMessage(contextLogger);
        message.setPayload(MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads,
                encodedPresignedUrlPayload, DECIDER_MESSAGE_TYPE_PRESIGNED_URL));
        spiedMessageClientBase.sendMessageUnsafe(message, eventClientRx)
                .test()
                .awaitCount(1)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(
                s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        assertEquals(message.withTotalMessageSize(0), outgoingMessage);
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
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
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture());
    }

    @Test
    public void sendMessageFailureTest_invalidPresignedUrl() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException(INVALID_PRESIGNED_URL_ERROR_MESSAGE)));
        spiedMessageClientBase.sendMessageUnsafe(message, eventClientRx)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFBadRequestException.class, INVALID_PRESIGNED_URL_ERROR_MESSAGE);
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture());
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
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture());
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
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, never()).uploadMessageToS3(s3MessageCaptor.capture());
    }

    /**
     * When replaying a fact, we just resend the original fact "as is".
     */
    @Test
    public void testReplayFact() {
        runReplayTest(createMockNotificationMessage(contextLogger), null, false, false);
    }

    /**
     * When replaying a fact, we just resend the original fact after resetting the currentRetryCount.
     */
    @Test
    public void testReplayFailedFact() {
        runReplayTest(createMockNotificationMessage(contextLogger)
                .withCurrentRetryCount(4), null, false, false);
    }

    /**
     * When replaying a request, we just resend the original request "as is".
     * The child list of the caller should be updated.
     */
    @Test
    public void testReplayRequest() {
        runReplayTest(createMockActivityMessage(contextLogger), createMockDeciderMessage(contextLogger), false, false);
    }

    /**
     * When replaying a request, we just resend the original request after resetting the currentRetryCount.
     * The child list of the caller should be updated.
     */
    @Test
    public void testReplayFailedRequest() {
        runReplayTest(createMockActivityMessage(contextLogger)
                .withCurrentRetryCount(3), createMockDeciderMessage(contextLogger), false, false);
    }

    /**
     * When replaying a response, we actually replay the original request.
     * Verify that the request was properly reconstituted from the S3 details of the response.
     * The child list of the caller should be updated.
     */
    @Test
    public void testReplayResponse() {
        Message request = createMockDeciderMessage(contextLogger);
        runReplayTest(createMockDeciderResponseMessage(contextLogger, request), request, false, false);
    }

    /**
     * When replaying a response, we actually replay the original request.
     * Verify that the request was properly reconstituted from the S3 details of the response and retry count is reset.
     * The child list of the caller should be updated.
     */
    @Test
    public void testReplayFailedResponse() {
        Message request = createMockDeciderMessage(contextLogger);
        runReplayTest(createMockDeciderResponseMessage(contextLogger, request)
                .withCurrentRetryCount(6), request, false, false);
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
        responseMessage.getS3Details().getRequestDetails().withRequestRetrialConfiguration(null);
        runReplayTest(responseMessage, requestMessage, false, false);
    }


    /**
     * When replaying an MR fact from the originating region, it needs to forward to the destination region but
     * otherwise the payload is sent "as is".
     */
    @Test
    public void testReplayMultiRegionFactFromOriginatingRegion() {
        runReplayTest(createMockNotificationMessage(contextLogger)
                .withDestinationTLRegion(OTHER_REGION)
                .withOriginatingTLRegion(CURRENT_TL_REGION), null, true, false);
    }

    /**
     * When replaying an MR fact from the destination region, it can send it directly "as is".
     */
    @Test
    public void testReplayMultiRegionFactFromDestinationRegion() {
        runReplayTest(createMockNotificationMessage(contextLogger)
                .withDestinationTLRegion(CURRENT_TL_REGION)
                .withOriginatingTLRegion(OTHER_REGION), null, false, false);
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
        Message requestMessage = createMockDeciderMessage(contextLogger);
        Message responseMessage = createMockDeciderResponseMessage(contextLogger, requestMessage);
        runReplayTest(createMockMultiRegionResponseMessage(responseMessage), requestMessage, false, true);

    }

    @Test
    public void testUnpauseTransactionWorkflow() {
        TLJsonObject object = TLJsonObject.tlFromJson(TWR_TEST_JSON).get();
        object.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.PAUSED);
        Message existingMessage = createMockDeciderResponseMessage(contextLogger);
        existingMessage.setPayload(object.toString());
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any())).thenReturn(Single.just(existingMessage));

        spiedMessageClientBase.unpauseTransactionWorkflowBase(object, "child-id", "ownerId")
                .doOnComplete(() -> System.out.println("send message succeeded."))
                .doOnError(e -> System.out.println("send message error encountered: " + e))
                .test()
                .awaitCount(1)
                .assertResult();
        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(adapter, times(1)).uploadMessageToS3(s3MessageCaptor.capture());
        Message outgoingMessage = s3MessageCaptor.getValue();
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        assertEquals(existingMessage, outgoingMessage);
        verify(memcachedClient, times(1)).delete(
                eq(MESSAGE_STATE_PREFIX + MessageUtils.getLatestMessageStackEntry(existingMessage).getMessageProcessingId()));
    }

    @Test
    public void testSetMessageStateInMemcachedByMessageProcessingId() {
        String mockProcessingId = "msg-processing-id";
        MPFMessageStateHolder messageStateToUpdate = new MPFMessageStateHolder();
        messageStateToUpdate.setMessageProcessingIdKey(mockProcessingId);
        messageStateToUpdate.setMessageState(MPFMessageState.POISON);

        when(memcachedClient.set(anyString(), anyString(), anyInt())).thenReturn(Single.just(true));

        spiedMessageClientBase.setMessageStateInMemcachedByMessageProcessingId(mockProcessingId, MPFMessageState.POISON)
                .test()
                .assertComplete()
                .assertNoErrors();

        verify(memcachedClient, times(1)).set(
                eq(messageStateToUpdate.getMessageStateKeyForMemcached()),
                eq(messageStateToUpdate.getMessageStateValueForMemcached()),
                eq((int) (EnvironmentUtils.getMessageStateCacheExpiryMinutes() * 60L))
        );
    }

    @Test
    public void testSetMessageStateInMemcachedByMessageProcessingId_error() {
        String mockProcessingId = "msg-processing-id";
        MPFMessageStateHolder messageStateToUpdate = new MPFMessageStateHolder();
        messageStateToUpdate.setMessageProcessingIdKey(mockProcessingId);
        messageStateToUpdate.setMessageState(MPFMessageState.POISON);

        String mockErrorMessage = "Mock Error Message";
        Throwable mockException = new RuntimeException(mockErrorMessage);

        when(memcachedClient.set(anyString(), anyString(), anyInt())).thenReturn(Single.error(mockException));

        spiedMessageClientBase.setMessageStateInMemcachedByMessageProcessingId(mockProcessingId, MPFMessageState.POISON)
                .test()
                .assertError(mockException)
                .assertErrorMessage(mockErrorMessage);

        verify(memcachedClient, times(1)).set(
                eq(messageStateToUpdate.getMessageStateKeyForMemcached()),
                eq(messageStateToUpdate.getMessageStateValueForMemcached()),
                eq((int)(EnvironmentUtils.getMessageStateCacheExpiryMinutes() * 60L))
        );

        verify(contextLogger).error(eq("Failed to update message state in Memcached with key '"
                + messageStateToUpdate.getMessageStateKeyForMemcached() + "' and value '"
                + messageStateToUpdate.getMessageStateValueForMemcached() + "'"),
                eq(mockException));
    }

    /**
     * Standard test harness for replay scenarios.
     *
     * @param message                     the message being replayed
     * @param parentMessage               the parent message (e.g. the request if message is a response), may be null
     *                                    for facts and requests
     * @param expectMultiRegionForwarding should the test expect the message to be forwarded to another region?
     * @param parentInOtherRegion         should the test assume that the parent message is accessible in the current region?
     */
    private void runReplayTest(Message message,
                               Message parentMessage,
                               boolean expectMultiRegionForwarding,
                               boolean parentInOtherRegion) {
        // mock published time to verify it's different in deterministic manner
        message.setMessagePublishedTime(0);

        // Mock the actual sending logic on the spy.  We just want to verify the argument passed to it
        // *AFTER* all validations have been applied.
        doReturn(Completable.complete()).when(spiedMessageClientBase).sendKafkaMessage(any(Message.class),
                anyBoolean(), anyBoolean(), anyBoolean(), any(EventClientHolder.class));

        // Mock the downloading from S3 logic.

        when(mpfs3Helper.getAndDecodeS3File(eq(message.getS3MessageKey()),
                any(ContextLogger.class))).thenReturn(Single.just(message));

        // Mock getting the parent message from S3 using stack entry
        if (parentMessage != null) {
            if (parentInOtherRegion) {
                // Simulate failed attempt to get parent message in wrong region.
                when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(),
                        any(ContextLogger.class))).thenReturn(Single.error(new Throwable()));
            } else {
                // Simulate successful fetching of parent message from stack entry.
                when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(),
                        any(ContextLogger.class))).thenReturn(Single.just(parentMessage));
            }
        }

        // Verify that the request child list is empty to begin with.
        assertEquals(0, message.getS3Details().getChildList().size());

        // mock size of pre-signed urls in message to replay
        long mockPresignedUrlSize = 5000;
        long allowedSizeDelta = 50;
        long messageSize = Json.encode(message).length();
        if (parentMessage != null && message.getMessageClass().isResponse) {
            long requestMessageSize = Json.encode(parentMessage.withContextVariables(new HashMap<>())).length();
            message.getS3Details().getRequestDetails()
                    .setRequestTotalMessageSize(requestMessageSize + mockPresignedUrlSize);
        } else if (expectMultiRegionForwarding) {
            message.setTotalMessageSize(mockPresignedUrlSize);
        } else {
            message.setTotalMessageSize(mockPresignedUrlSize + messageSize);
        }

        // Call the method we are validating.
        spiedMessageClientBase.sendUpdatedMessageForReplay(message.getS3MessageKey())
                .test()
                .awaitCount(1)
                .assertResult();

        // Capture the message passed to the (mocked) sending method.
        verify(spiedMessageClientBase).sendKafkaMessage(s3MessageCaptor.capture(), anyBoolean(), anyBoolean(),
                anyBoolean(), any(EventClientHolder.class));
        Message replayedMessage = s3MessageCaptor.getValue();

        // If multiregion forwarding happened, then unwrap the replayed message.
        if (expectMultiRegionForwarding) {
            replayedMessage = decodeOutboundAppS3Message(replayedMessage.getPayload());
        }

        // Since sendKafkaMessage is mocked out which is where messageFileSize is added back, verify the url size is approximated
        assertTrue(Math.abs(replayedMessage.getTotalMessageSize() - mockPresignedUrlSize)
                <= allowedSizeDelta);

        // Verify that context variables, published time, and currentRetryCount are reset
        assertTrue(replayedMessage.getContextVariables().isEmpty());
        assertNotEquals(replayedMessage.getMessagePublishedTime(), message.getMessagePublishedTime());
        assertFalse(replayedMessage.getMessageReplayTimes().isEmpty());
        assertEquals(replayedMessage.getMessagePublishedTime(), replayedMessage.getMessageReplayTimes().get(0).longValue());
        assertEquals(0, replayedMessage.getCurrentRetryCount());

        if (message.getMessageClass().isResponse) {
            // For responses, verify that we are replaying the original request.
            MessageRequestDetail requestDetails = message.getS3Details().getRequestDetails();
            assertEquals(requestDetails.getRequestMessageType(), replayedMessage.getMessageType());
            assertEquals(requestDetails.getRequestMessageService(), replayedMessage.getMessageService());
            assertEquals(requestDetails.getRequestPayloadSchemaName(), replayedMessage.getPayloadSchemaName());
            assertEquals(requestDetails.getRequestPayload(), replayedMessage.getPayload());
            assertEquals(requestDetails.getRequestMessageClass(), replayedMessage.getMessageClass());
            assertEquals(requestDetails.getRequestPartitionGroupConfiguration(), replayedMessage.getPartitionGroupConfiguration());
            assertTrue(new ReflectionEquals(requestDetails.getRequestMessageContext()).matches(replayedMessage.getContext())); // missing a proper equals method
            assertNull(replayedMessage.getS3Details().getRequestDetails());

            // Verify that the origin / destination have been flipped.
            assertEquals(message.getOriginatingTLRegion(), replayedMessage.getDestinationTLRegion());

            // Verify that the retrial configuration was copied or a default was used.
            if (requestDetails.getRequestRetrialConfiguration() == null) {
                MessageRetrialConfiguration defaultConfig = MessageUtils.createRetrialConfigurationIfNeeded(null);
                assertTrue(new ReflectionEquals(defaultConfig).matches(replayedMessage.getRetrialConfiguration())); // missing a proper equals method
            } else {
                assertTrue(new ReflectionEquals(requestDetails.getRequestRetrialConfiguration()).matches(replayedMessage.getRetrialConfiguration())); // missing a proper equals method
            }

            verify(memcachedClient).delete(eq(MESSAGE_STATE_PREFIX + replayedMessage.getMessageProcessingId()));

        } else {
            // Verify that the fact or request message was replayed "as-is" except for totalMessageSize and published time and messageReplayedTimes.
            assertEquals(Json.encode(message.withTotalMessageSize(0).withCurrentRetryCount(0)),
                    Json.encode(replayedMessage.withTotalMessageSize(0)
                            .withMessagePublishedTime(0)
                            .withMessageReplayTimes(List.of()))); // quick and dirty deep equals
        }

        // verify that the request child list is updated
        if (parentMessage != null && !parentInOtherRegion) {
            assertEquals(1, parentMessage.getS3Details().getChildList().size());
        }

        // If multiregion forwarding happened, verify the metrics.
        if (expectMultiRegionForwarding) {
            incrementMultiRegionMessageCountAndValidateMetric();
        }
    }

    private void incrementMultiRegionMessageCountAndValidateMetric() {
        assertEquals(++multiRegionMessageCount, (int) ModuleCollection.getItem(moduleContext,
                MetricRegistry.class).counter(MULTIREGION_PROCESSOR_MESSAGE_COUNT).count(), 0.0);
    }

    @Test
    public void testBuildSpanOperationInfo() {
        Message parent = MPFBaseUtil.createMockDeciderMessage(contextLogger);

        ProcessMessageOperationInformation info = spiedMessageClientBase.buildSpanOperationInfo(parent, "proc-123");

        assertEquals("PROCESS_MESSAGE", info.getSpanOperationType().name());
        assertEquals("app-name:decider:v1", info.getOperationIdentifier());
        assertEquals("proc-123", info.getProcessingIdentifier());
        assertEquals("app-name:decider-service:v1", info.getMessageService());
        assertEquals("app-name:decider:v1", info.getMessageType());
        assertEquals("licens-ePlate", info.getLicensePlate());
        assertEquals("ownerId", info.getOwnerId());
    }

    @Test
    public void testInitiateSpan() {
        ProcessMessageOperationInformation info = new ProcessMessageOperationInformation();
        info.withInternalRequestHeaders(new HeadersInternalRequestHeaderV2()); // Prevent NPE

        TLOperation mockOp = mock(TLOperation.class);
        when(mockedTracer.sendRequest(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(mockOp);

        // Execute with enableTracing = true
        Try<TLOperation> result = spiedMessageClientBase.initiateSpan(info);

        // Verify Vert.x tracer was called with ALWAYS policy and MESSAGING SpanKind
        assertTrue(result.isSuccess());
        // verify(mockedTracer).sendRequest(any(), eq(SpanKind.MESSAGING), eq(TracingPolicy.ALWAYS), eq(info), any(), any(), any());
        verify(mockedTracer).sendRequest(any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    public void testEndSpan() {
        ProcessMessageOperationInformation info = new ProcessMessageOperationInformation();
        TLOperation mockOp = mock(TLOperation.class);
        Throwable exception = new RuntimeException("test error");

        // Execute
        Try<Void> result = spiedMessageClientBase.endSpan(mockOp, info, exception);

        // Verify Vert.x tracer sendResponse was triggered
        assertTrue(result.isSuccess());
        verify(mockedTracer).receiveResponse(any(), eq(info), eq(mockOp), eq(exception), any());
    }

}
