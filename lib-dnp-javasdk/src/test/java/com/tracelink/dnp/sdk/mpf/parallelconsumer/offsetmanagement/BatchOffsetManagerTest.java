/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderProcessorRxV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpNotificationProcessorRxV2;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MPFKafkaClient;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.opentelemetry.context.Context;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.Handler;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.common.KafkaException;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient.REQUEST_TOO_LARGE_STATUS_CODE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockKafkaOutboundMessageWrappers;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockS3ThrottlingException;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_S3_THROTTLING_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_KAFKA_COMMIT_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_REDIS_COMMIT_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_SEND_MESSAGE_ERROR_RETRY_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_SEND_MESSAGE_ERROR_SKIP_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_SEND_MESSAGE_RETRY_COUNT_TAG;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFConfigRetriever.class, MPFKafkaProducer.class,
                MessageUtils.class, TLOpenTelemetryClientVertxImpl.class})
public class BatchOffsetManagerTest {

    private static final Long BATCH_INTERVAL_MILLISEC = 10_000L;
    private static final int BATCH_MAX_SIZE = 5;
    private static final String CONSUMER_GROUP_NAME = "test-app:pipeline";
    private static final String TOPIC = "test-app:testTopic";
    public static final String MESSAGE_TYPE = "test-app:messageType:v1";
    private BatchOffsetManager batchOffsetManager;
    private TLMessagePipeline messagePipeline;
    private MPFRedisClient mpfRedisClient;
    private MPFKafkaClient mpfKafkaClient;
    private MPFKafkaProducer mpfKafkaProducer;
    private DefaultMetricRegistry metricRegistry;
    private Counter counter;
    private Counter sqsSendRetryCounter;
    private Counter sqsSendSkipCounter;
    private Vertx vertx;
    private TLMessagePipelineManager pipelineManager;
    private MPFConfigRetriever mpfConfigRetriever;
    private DnpNotificationProcessorRxV2 processor;
    private DnpNotificationProcessorRxV2 processor2;
    private DnpContextRx context;
    private ArgumentCaptor<List<Pair<String, String>>> preCommitHookCaptor;
    private ArgumentCaptor<KafkaOutboundMessageWrapper> publishMessageCaptor;
    private static TestScheduler testScheduler;
    private static TestScheduler testIoScheduler;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", BatchOffsetManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        testScheduler = new TestScheduler();
        testIoScheduler = new TestScheduler();
        RxJavaPlugins.setComputationSchedulerHandler(s -> testScheduler);
        RxJavaPlugins.setIoSchedulerHandler(s -> testIoScheduler);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", BatchOffsetManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        preCommitHookCaptor = ArgumentCaptor.forClass(List.class);
        publishMessageCaptor = ArgumentCaptor.forClass(KafkaOutboundMessageWrapper.class);

        PowerMockito.spy(MessageUtils.class);

        TraceMessageOperationInformation mockOpInfo = new TraceMessageOperationInformation();

        TLOperation mockOperation = mock(TLOperation.class);
        PowerMockito.doReturn(Try.success(mockOperation)).when(MessageUtils.class, "initiateSpan",
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TraceMessageOperationInformation.class), any());

        PowerMockito.doReturn(Try.success(null)).when(MessageUtils.class, "endSpan",
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TLOperation.class), any(TraceMessageOperationInformation.class), any());

        mpfRedisClient = mock(MPFRedisClient.class);
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFRedisClient.class, "INSTANCE", mpfRedisClient, true));
        when(mpfRedisClient.rxSetMultipleHashFields(anyString(), anyMap())).thenReturn(Completable.complete());

        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFConfigRetriever.class, "INSTANCE", mpfConfigRetriever, true));
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(true);
        when(mpfConfigRetriever.blockConsumptionOnSqsError()).thenReturn(true);

        mpfKafkaProducer = mock(MPFKafkaProducer.class);
        when(mpfKafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class))).thenReturn(Completable.complete());
        mockStatic(MPFKafkaProducer.class);
        when(MPFKafkaProducer.getInstance()).thenReturn(mpfKafkaProducer);


        ActionFetchAppMessageInfoMessagePipelineTypeDef pipelineConfig = new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withParallelConsumer(new ParallelConsumer()
                        .withBatchIntervalMillisec(BATCH_INTERVAL_MILLISEC.intValue())
                        .withBatchMaxSize(BATCH_MAX_SIZE)
                        .withMaxMessageProcessingTimeInMins(2)
                        .withRedisCommitIntervalMessages(10)
                        .withRedisCommitIntervalMs(500)
                        .withKafkaCommitIntervalMessages(50)
                        .withKafkaCommitIntervalMs(1000)
                        .withIsBatchProcessingEnabled(true))
                .withIsParallelConsumerEnabled(true)
                .withMaxMessageProcessingTimeInMins(2);

        MPFKafkaConfig kafkaConfig = new MPFKafkaConfig().withConsumerGroupName(CONSUMER_GROUP_NAME);

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(this.getClass());

        vertx = mock(Vertx.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        VertxTracer mockedTracer = mock(VertxTracer.class);
        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);

        MPFContextReqsCarrier contxtReqs = mock(MPFContextReqsCarrier.class);

        pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getVertx()).thenReturn(vertx);
        when(pipelineManager.getContextLogger()).thenReturn(logger);
        when(pipelineManager.handleSqsRateLimitError(anyList())).thenReturn(Completable.complete());
        when(pipelineManager.getContextReqs()).thenReturn(contxtReqs);

        messagePipeline = mock(TLMessagePipeline.class);
        when(messagePipeline.getConfig()).thenReturn(pipelineConfig);
        when(messagePipeline.getPipelineManager()).thenReturn(pipelineManager);
        when(messagePipeline.getMpfKafkaConfig()).thenReturn(kafkaConfig);
        when(messagePipeline.pauseAllConsumers(any(TLMessagePipeline.PauseType.class)))
                .thenReturn(Completable.complete());
        when(messagePipeline.resumeAllConsumers(any(TLMessagePipeline.PauseType.class)))
                .thenReturn(Completable.complete());

        mpfKafkaClient = mock(MPFKafkaClient.class);
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.complete());

        DistributionSummary summary = mock(DistributionSummary.class);
        counter = mock(Counter.class);
        sqsSendRetryCounter = mock(Counter.class);
        sqsSendSkipCounter = mock(Counter.class);

        metricRegistry = mock(DefaultMetricRegistry.class);
        when(metricRegistry.summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList()))
                .thenReturn(summary);
        when(metricRegistry.summary(any(Class.class), eq(PC_REDIS_COMMIT_SIZE), anyList()))
                .thenReturn(summary);
        when(metricRegistry.counter(any(Class.class), eq(MESSAGE_S3_THROTTLING_ERROR_COUNTER), ArgumentMatchers.<Pair<String, String>>any()))
                .thenReturn(counter);
        when(metricRegistry.counter(any(Class.class), eq(SQS_SEND_MESSAGE_ERROR_RETRY_COUNTER), ArgumentMatchers.<Pair<String, String>>any()))
                .thenReturn(sqsSendRetryCounter);
        when(metricRegistry.counter(any(Class.class), eq(SQS_SEND_MESSAGE_ERROR_SKIP_COUNTER), ArgumentMatchers.<Pair<String, String>>any()))
                .thenReturn(sqsSendSkipCounter);

        batchOffsetManager = spy(new BatchOffsetManager(messagePipeline, mpfKafkaClient, metricRegistry));

        context = mock(DnpContextRx.class);

        processor = mock(DnpNotificationProcessorRxV2.class);
        when(processor.buildTlContextForPreCommitHook(any(DnpContextBuilder.BuilderType.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class)))
                .thenReturn(Single.just(context));
        when(processor.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.complete());
        when(processor.getBuilderType()).thenReturn(DnpContextBuilder.BuilderType.RX);

        processor2 = mock(DnpNotificationProcessorRxV2.class);
        when(processor2.buildTlContextForPreCommitHook(any(DnpContextBuilder.BuilderType.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class)))
                .thenReturn(Single.just(context));
        when(processor2.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.complete());
        when(processor2.getBuilderType()).thenReturn(DnpContextBuilder.BuilderType.RX);
    }

    @Test
    public void testInit() {
        batchOffsetManager.init();

        verify(vertx).setPeriodic(eq(BATCH_INTERVAL_MILLISEC), any(Handler.class));
    }

    @Test
    public void testOnCompletedProcessingAddsMessageToCorrectPartitionQueue() {
        MessageHolder messageHolder = getMessageHolder(TOPIC, 0, mockAdapter("mpId-1234"));

        batchOffsetManager.onCompletedProcessing(messageHolder);

        LinkedMap<TopicPartition, ConcurrentLinkedDeque<MessageHolder>> processedMessageQueueByPartition =
                Whitebox.getInternalState(batchOffsetManager, "processedMessageQueueByPartition", BatchOffsetManager.class);

        verify(batchOffsetManager).onCompletedProcessing(messageHolder);
        assertEquals(1, processedMessageQueueByPartition.size());
        assertTrue(processedMessageQueueByPartition.containsKey(messageHolder.getTopicPartition()));
        assertEquals(1, processedMessageQueueByPartition.get(messageHolder.getTopicPartition()).size());
        assertEquals(messageHolder, processedMessageQueueByPartition.get(messageHolder.getTopicPartition()).peek());

        AtomicInteger messagesReadyToCommit = Whitebox.getInternalState(batchOffsetManager, "messagesReadyToCommit", BatchOffsetManager.class);

        assertEquals(1, messagesReadyToCommit.get());
    }

    @Test
    public void testBatchCommitTriggered() {
        List<Pair<String, String>> mpIdMsgTypePairs = new ArrayList<>();
        List<MessageAdapter> adapters = new ArrayList<>();
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            adapters.add(messageAdapter);
            mpIdMsgTypePairs.add(Pair.of(mpId, MESSAGE_TYPE));
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, i, messageAdapter));
        }

        testIoScheduler.advanceTimeBy(2, TimeUnit.SECONDS);

        verify(processor).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
        verify(messagePipeline, never()).pauseAllConsumers(any());
        List<Pair<String, String>> captured = preCommitHookCaptor.getValue();
        assertTrue(captured.containsAll(mpIdMsgTypePairs));
        Map<TopicPartition, Long> offsetTracker = Whitebox.getInternalState(batchOffsetManager, "offsetTracker", OffsetManager.class);
        assertEquals(BATCH_MAX_SIZE, offsetTracker.values().size());
        assertEquals(BATCH_MAX_SIZE, adapters.size());
        adapters.forEach(adapter -> verify(adapter).setMessageStateInMemcached());
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void testBatchCommitTriggeredWithOutgoingMessages() {
        List<Pair<String, String>> mpIdMsgTypePairs = new ArrayList<>();
        List<MessageAdapter> adapters = new ArrayList<>();
        MPFS3Helper mpfs3Helper = mock(MPFS3Helper.class);
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            HeaderContextV2 headersContext = mock(HeaderContextV2.class);
            when(headersContext.getOwnerId()).thenReturn("00000000-0000-0000-0000-000000000000");
            HeadersInternalRequestHeaderV2 requestHeader = mock(HeadersInternalRequestHeaderV2.class);
            when(requestHeader.getContext()).thenReturn(headersContext);
            when(requestHeader.getDataspace()).thenReturn("default");
            MessageContext messageContext = mock(MessageContext.class);
            when(messageContext.getHeaders()).thenReturn(requestHeader);
            Message message = mock(Message.class);
            when(message.getContext()).thenReturn(messageContext);
            when(messageAdapter.getMessage()).thenReturn(message);
            ModuleContext moduleContext = mock(ModuleContext.class);
            when(moduleContext.getApplicationName()).thenReturn("test-app");
            when(messageAdapter.getModuleContext()).thenReturn(moduleContext);
            when(messageAdapter.getMessageLogger()).thenReturn(mock(ContextLogger.class));
            adapters.add(messageAdapter);
            when(mpfs3Helper.addMessageSentTag(anyString(), any(S3TypeEnum.class), anyString()))
                    .thenReturn(Completable.complete());
            when(messageAdapter.getMpfS3Helper()).thenReturn(mpfs3Helper);
            mpIdMsgTypePairs.add(Pair.of(mpId, MESSAGE_TYPE));
            MessageHolder holder = getMessageHolder(i, messageAdapter,1);
            if (i % 2 == 0) {
                List<KafkaOutboundMessageWrapper> wrappers = holder.getOutgoingMessages();
                wrappers.forEach(wrapper -> {
                    MPFS3TagFile tagFile = new MPFS3TagFile().withS3Key("messageS3Key")
                            .withS3TypeEnum(S3TypeEnum.STATIC);
                    Whitebox.setInternalState(wrapper, "mpfS3TagFile", tagFile, KafkaOutboundMessageWrapper.class);
                    Whitebox.setInternalState(wrapper, "s3MessageKey", "messageFileS3Key", KafkaOutboundMessageWrapper.class);
                });
            }
            batchOffsetManager.onCompletedProcessing(holder);
        }

        testIoScheduler.advanceTimeBy(2, TimeUnit.SECONDS);

        verify(processor).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
        verify(messagePipeline, never()).pauseAllConsumers(any());
        List<Pair<String, String>> captured = preCommitHookCaptor.getValue();
        assertTrue(captured.containsAll(mpIdMsgTypePairs));
        Map<TopicPartition, Long> offsetTracker = Whitebox.getInternalState(batchOffsetManager, "offsetTracker", OffsetManager.class);
        assertEquals(BATCH_MAX_SIZE, offsetTracker.values().size());
        assertEquals(BATCH_MAX_SIZE, adapters.size());
        adapters.forEach(adapter -> verify(adapter).setMessageStateInMemcached());
        verify(mpfKafkaProducer, times(BATCH_MAX_SIZE)).publishKafkaMessage(publishMessageCaptor.capture());
        assertEquals(BATCH_MAX_SIZE, publishMessageCaptor.getAllValues().size());
        verify(mpfs3Helper, times(3))
                .addMessageSentTag(eq("static/default/test-app/ownerid=00000000-0000-0000-0000-000000000000/messageS3Key"),
                        eq(S3TypeEnum.STATIC), eq("messageFileS3Key"));
    }

    @Test
    public void testBatchCommitTriggeredErrorSettingMessageState() {
        List<Pair<String, String>> mpIdMsgTypePairs = new ArrayList<>();
        List<MessageAdapter> adapters = new ArrayList<>();
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            when(messageAdapter.setMessageStateInMemcached())
                    .thenReturn(Completable.error(new ServiceTemporaryUnavailableException("Redis is not available")));
            adapters.add(messageAdapter);
            mpIdMsgTypePairs.add(Pair.of(mpId, MESSAGE_TYPE));
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, i, messageAdapter));
        }

        testIoScheduler.advanceTimeBy(2, TimeUnit.SECONDS);

        verify(processor).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
        verify(messagePipeline, never()).pauseAllConsumers(any());
        List<Pair<String, String>> captured = preCommitHookCaptor.getValue();
        assertTrue(captured.containsAll(mpIdMsgTypePairs));
        Map<TopicPartition, Long> offsetTracker = Whitebox.getInternalState(batchOffsetManager, "offsetTracker", OffsetManager.class);
        assertEquals(BATCH_MAX_SIZE, offsetTracker.values().size());
        assertEquals(BATCH_MAX_SIZE, adapters.size());
        adapters.forEach(adapter -> verify(adapter).setMessageStateInMemcached());
    }

    @Test
    public void testBatchCommitMultipleProcessors() {
        List<Pair<String, String>> mpIdMsgTypePairs = new ArrayList<>();
        List<Pair<String, String>> mpIdMsgTypePairs2 = new ArrayList<>();
        DnpDeciderProcessorRxV2 processor2 = mock(DnpDeciderProcessorRxV2.class);
        when(processor2.buildTlContextForPreCommitHook(any(DnpContextBuilder.BuilderType.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class)))
                .thenReturn(Single.just(context));
        when(processor2.preCommitHook(any(DnpContextRx.class), anyList())).thenReturn(Completable.complete());
        when(processor2.getBuilderType()).thenReturn(DnpContextBuilder.BuilderType.RX);
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            when(messageAdapter.getMessageLogger()).thenReturn(mock(ContextLogger.class));
            DnpBaseMessageProcessorV2 processorToUse;
            if (i % 2 == 0) {
                processorToUse = processor;
                mpIdMsgTypePairs.add(Pair.of(mpId, MESSAGE_TYPE));
            } else {
                processorToUse = processor2;
                mpIdMsgTypePairs2.add(Pair.of(mpId, MESSAGE_TYPE));
            }
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, i, messageAdapter, processorToUse)
                    .withOutgoingMessages(MPFBaseUtil.getMockKafkaOutboundMessageWrappers(i)));
        }

        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);

        verify(processor).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(processor2).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor2).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
        verify(messagePipeline, never()).pauseAllConsumers(any());
        List<List<Pair<String, String>>> captured = preCommitHookCaptor.getAllValues();
        assertEquals(2, captured.size());
        assertEquals(3, captured.get(0).size());
        assertTrue(captured.get(0).containsAll(mpIdMsgTypePairs));
        assertEquals(2, captured.get(1).size());
        assertTrue(captured.get(1).containsAll(mpIdMsgTypePairs2));

        verify(mpfKafkaProducer, times(BATCH_MAX_SIZE * 2)).publishKafkaMessage(publishMessageCaptor.capture());
        assertEquals(BATCH_MAX_SIZE * 2, publishMessageCaptor.getAllValues().size());
    }

    @Test
    public void testPauseConsumersWhenExceedsBackpressureThreshold() {
        // Add messages up to the backpressure threshold
        IntStream.range(0, 20)
                .parallel()
                .forEach(i -> {
                    MessageAdapter adapter = mockAdapter("mpId-" + i);
                    batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, 0, adapter));
                });

        // Verify that consumers are paused
        verify(messagePipeline).pauseAllConsumers(eq(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE));
        AtomicBoolean isPausedForBackpressure = Whitebox.getInternalState(batchOffsetManager, "isPausedForBackpressure");
        assertTrue(isPausedForBackpressure.get());

        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);

        verify(processor, atLeastOnce()).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor, atLeastOnce()).preCommitHook(eq(context), anyList());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
    }

    @Test
    public void testPauseConsumersError() {
        when(messagePipeline.pauseAllConsumers(any(TLMessagePipeline.PauseType.class)))
                .thenReturn(Completable.error(new KafkaException("Error pausing consumers")));
        // Add messages up to the backpressure threshold
        IntStream.range(0, 20)
                .parallel()
                .forEach(i -> {
                    MessageAdapter adapter = mockAdapter("mpId-" + i);
                    batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, 0, adapter));
                });
        testIoScheduler.advanceTimeBy(100, TimeUnit.MILLISECONDS);
        // Verify that consumers are paused
        verify(messagePipeline, atLeastOnce()).pauseAllConsumers(eq(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE));
        AtomicBoolean isPausedForBackpressure = Whitebox.getInternalState(batchOffsetManager, "isPausedForBackpressure");
        assertFalse(isPausedForBackpressure.get());

        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);

        verify(processor, atLeastOnce()).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor, atLeastOnce()).preCommitHook(eq(context), anyList());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
    }

    @Test
    public void testResumeConsumersWhenLessThanBatchSize() {
        ArgumentCaptor<Handler<Long>> timerCaptor = ArgumentCaptor.forClass(Handler.class);

        batchOffsetManager.init();
        verify(vertx, atLeastOnce()).setPeriodic(eq(BATCH_INTERVAL_MILLISEC), timerCaptor.capture());

        Whitebox.setInternalState(batchOffsetManager, "isPausedForBackpressure", new AtomicBoolean(true), BatchOffsetManager.class);

        Handler<Long> timerHandler = timerCaptor.getValue();
        timerHandler.handle(1L);

        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);

        verify(messagePipeline).resumeAllConsumers(eq(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE));
        assertFalse(((AtomicBoolean) Whitebox.getInternalState(batchOffsetManager, "isPausedForBackpressure", BatchOffsetManager.class)).get());
    }

    @Test
    public void testResumeConsumersError() {
        when(messagePipeline.resumeAllConsumers(any(TLMessagePipeline.PauseType.class)))
                .thenReturn(Completable.error(new KafkaException("Error resuming consumers")))
                .thenReturn(Completable.complete());
        ArgumentCaptor<Handler<Long>> timerCaptor = ArgumentCaptor.forClass(Handler.class);

        batchOffsetManager.init();
        verify(vertx, atLeastOnce()).setPeriodic(eq(BATCH_INTERVAL_MILLISEC), timerCaptor.capture());

        Whitebox.setInternalState(batchOffsetManager, "isPausedForBackpressure", new AtomicBoolean(true), BatchOffsetManager.class);

        Handler<Long> timerHandler = timerCaptor.getValue();
        timerHandler.handle(1L);

        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);

        verify(messagePipeline).resumeAllConsumers(eq(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE));
        assertTrue(((AtomicBoolean) Whitebox.getInternalState(batchOffsetManager, "isPausedForBackpressure", BatchOffsetManager.class)).get());

        timerHandler.handle(1L);

        testIoScheduler.advanceTimeBy(1, TimeUnit.SECONDS);

        verify(messagePipeline, times(2)).resumeAllConsumers(eq(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE));
        assertFalse(((AtomicBoolean) Whitebox.getInternalState(batchOffsetManager, "isPausedForBackpressure", BatchOffsetManager.class)).get());
    }

    @Test
    public void testExceptionInPreCommitHook() {
        when(processor.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(new RetryableException("Error in pre commit hook")));
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            when(messageAdapter.getMessageLogger()).thenReturn(mock(ContextLogger.class));
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, i, messageAdapter));
        }

        testIoScheduler.advanceTimeBy(2, TimeUnit.SECONDS);

        verify(processor, atLeastOnce()).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor, atLeastOnce()).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
        verify(mpfKafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void testExceptionPublishingMessages() {
        when(mpfKafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.complete())
                .thenReturn(Completable.error(new KafkaException("Mock failure to publish to Kafka")))
                .thenReturn(Completable.error(new KafkaException("Mock failure to publish to Kafka")))
                .thenReturn(Completable.error(new KafkaException("Mock failure to publish to Kafka")))
                .thenReturn(Completable.error(new KafkaException("Mock failure to publish to Kafka")))
                .thenReturn(Completable.error(new KafkaException("Mock failure to publish to Kafka")))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.complete())
                .thenReturn(Completable.error(new KafkaException("Mock failure to publish to Kafka")))
                .thenReturn(Completable.complete());
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            when(messageAdapter.getMessageLogger()).thenReturn(mock(ContextLogger.class));
            batchOffsetManager.onCompletedProcessing(getMessageHolder(i, messageAdapter, 1));
        }

        testIoScheduler.advanceTimeBy(10, TimeUnit.SECONDS);

        verify(processor, atLeastOnce()).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor, atLeastOnce()).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
        verify(mpfKafkaProducer, atLeast(11)).publishKafkaMessage(publishMessageCaptor.capture());
        assertEquals(11, publishMessageCaptor.getAllValues().size());
    }

    @Test
    public void tests3ThrottlingExceptionInPreCommitHook() {
        when(processor.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(getMockS3ThrottlingException()));
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            when(messageAdapter.getMessageLogger()).thenReturn(mock(ContextLogger.class));
            batchOffsetManager.onCompletedProcessing(getMessageHolder(i, messageAdapter,1));
        }

        testIoScheduler.advanceTimeBy(2, TimeUnit.SECONDS);

        verify(processor, atLeastOnce()).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor, atLeastOnce()).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager).handleSqsRateLimitError(anyList());
        verify(counter).increment();

        verify(mpfKafkaProducer, times(BATCH_MAX_SIZE)).publishKafkaMessage(publishMessageCaptor.capture());
        assertEquals(BATCH_MAX_SIZE, publishMessageCaptor.getAllValues().size());
    }

    @Test
    public void tests3ThrottlingFailToSendToSqs() {
        mockS3ThrottlingAndFailToSendSqs(SqsException.builder().build(), false, Map.of("1", 5));
    }

    @Test
    public void tests3ThrottlingFailToSendToSqsRetrySucceeds() {
        mockS3ThrottlingAndFailToSendSqs(SqsException.builder().build(), false, Map.of("1", 5));
        when(processor.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.complete());
        String mpId = "mpId-" + 10;
        MessageAdapter messageAdapter = mockAdapter(mpId);
        batchOffsetManager.onCompletedProcessing(getMessageHolder(0, messageAdapter, 10));
        testIoScheduler.advanceTimeBy(2, TimeUnit.SECONDS);
        verify(processor, times(2)).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor, times(5)).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager).handleSqsRateLimitError(anyList());
    }

    @Test
    public void tests3ThrottlingFailToSendToSqsDifferentRetryCounts() {
        mockS3ThrottlingAndFailToSendSqs(SqsException.builder().build(), false,
                // Put messages with retry at even indices to be on partition 0 to ensure will be sent to precommithook
                Map.of("1", 3, "21-30", 2), List.of(0, 0, 20, 0, 20));
    }

    @Test
    public void testS3ThrottlingSkipMessagesWhenBlockConsumptionOnSqsErrorIsFalse() {
        when(mpfConfigRetriever.blockConsumptionOnSqsError()).thenReturn(false);
        mockS3ThrottlingAndFailToSendSqs(SqsException.builder().build(), true, Map.of());
    }

    @Test
    public void testS3ThrottlingSkipMessagesWhenSqsRequestTooLarge() {
        mockS3ThrottlingAndFailToSendSqs(SqsException.builder().statusCode(REQUEST_TOO_LARGE_STATUS_CODE).build(), true, Map.of());
    }

    /**
     * Verify that if some messages in batch process successfully in preCommitHook they are not included in skip counter
     */
    @Test
    public void testS3ThrottlingSkipSomeMessagesWhenSqsRequestTooLarge() {
        when(pipelineManager.handleSqsRateLimitError(anyList()))
                .thenReturn(Completable.error(new CompletionException(SqsException.builder()
                        .statusCode(REQUEST_TOO_LARGE_STATUS_CODE).build())));
        when(processor.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(getMockS3ThrottlingException()));
        when(processor2.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.complete());
        for (int i = 0; i < 5; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            int partition = i % 2;
            DnpNotificationProcessorRxV2 processorRxV2 = partition == 0 ? processor : processor2;
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, partition, messageAdapter, processorRxV2));
        }
        testIoScheduler.advanceTimeBy(2, TimeUnit.SECONDS);

        verify(processor, atLeastOnce()).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(processor2).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager).handleSqsRateLimitError(anyList());
        verify(counter).increment();

        LinkedMap<TopicPartition, ConcurrentLinkedDeque<MessageHolder>> processedMessageQueueByPartition =
                Whitebox.getInternalState(batchOffsetManager, "processedMessageQueueByPartition", BatchOffsetManager.class);
        AtomicInteger messagesReadyToCommit = Whitebox.getInternalState(batchOffsetManager, "messagesReadyToCommit", BatchOffsetManager.class);

        verify(sqsSendSkipCounter).increment(3.0);
        assertTrue(processedMessageQueueByPartition.isEmpty());
        assertEquals(0, messagesReadyToCommit.get());
    }

    @Test
    public void testPublishKafkaMessages_OpenTelemetryTracingExecuted() throws Exception {
        String inboundMpId = "mpId-trace-test";
        String lp = "lp-" + inboundMpId;
        MessageAdapter messageAdapter = mockAdapter(inboundMpId);
        ContextLogger messageLogger = mock(ContextLogger.class);
        when(messageAdapter.getMessageLogger()).thenReturn(messageLogger);
        LocalOTelContextMap.put(lp, mock(Context.class));

        MessageHolder holder = getMessageHolder(TOPIC, 0, messageAdapter, 0L)
                .withOutgoingMessages(List.of(
                        getTraceableOutboundMessageWrapper("outbound-mp-1", "s3-key-1", lp),
                        getTraceableOutboundMessageWrapper("outbound-mp-2", "s3-key-2", lp)));

        Completable publishResult = Whitebox.invokeMethod(batchOffsetManager, "publishKafkaMessages", vertx, holder);
        publishResult
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfKafkaProducer, times(2)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));

        PowerMockito.verifyStatic(MessageUtils.class, times(1));
        MessageUtils.buildSendSpanContextByMessageProcessingIdMap(
                eq(messageAdapter), anyList(), any(TLOpenTelemetryClientVertxImpl.class));

        PowerMockito.verifyStatic(MessageUtils.class, times(2));
        MessageUtils.endSpan(
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TLOperation.class), any(TraceMessageOperationInformation.class), eq(null));

        assertEquals(null, LocalOTelContextMap.get(lp));
    }

    @Test
    public void testPublishKafkaMessages_WhenOutgoingPayloadDecodeFails_SkipsSpanEndAndPublishes() throws Exception {
        String inboundMpId = "mpId-trace-decode-failure";
        String lp = "lp-" + inboundMpId;
        MessageAdapter messageAdapter = mockAdapter(inboundMpId);
        ContextLogger messageLogger = mock(ContextLogger.class);
        when(messageAdapter.getMessageLogger()).thenReturn(messageLogger);
        LocalOTelContextMap.put(lp, mock(Context.class));

        MessageHolder holder = getMessageHolder(TOPIC, 0, messageAdapter, 0L)
                .withOutgoingMessages(List.of(getInvalidOutboundMessageWrapper("bad-s3-key")));

        Completable publishResult = Whitebox.invokeMethod(batchOffsetManager, "publishKafkaMessages", vertx, holder);
        publishResult
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));

        PowerMockito.verifyStatic(MessageUtils.class, times(1));
        MessageUtils.buildSendSpanContextByMessageProcessingIdMap(
                eq(messageAdapter), anyList(), any(TLOpenTelemetryClientVertxImpl.class));

        PowerMockito.verifyStatic(MessageUtils.class, never());
        MessageUtils.endSpan(
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TLOperation.class), any(TraceMessageOperationInformation.class), any());

        assertEquals(null, LocalOTelContextMap.get(lp));
    }

    @Test
    public void testPublishKafkaMessages_WhenSpanInitFails_DoesNotEndSpanAndStillPublishes() throws Exception {
        String inboundMpId = "mpId-trace-init-failure";
        String lp = "lp-" + inboundMpId;
        MessageAdapter messageAdapter = mockAdapter(inboundMpId);
        ContextLogger messageLogger = mock(ContextLogger.class);
        when(messageAdapter.getMessageLogger()).thenReturn(messageLogger);
        LocalOTelContextMap.put(lp, mock(Context.class));
        PowerMockito.doReturn(Try.failure(new RuntimeException("mock span init failure"))).when(MessageUtils.class, "initiateSpan",
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TraceMessageOperationInformation.class), any());

        MessageHolder holder = getMessageHolder(TOPIC, 0, messageAdapter, 0L)
                .withOutgoingMessages(List.of(getTraceableOutboundMessageWrapper("outbound-mp-init-fail", "s3-key-init-fail", lp)));

        Completable publishResult = Whitebox.invokeMethod(batchOffsetManager, "publishKafkaMessages", vertx, holder);
        publishResult
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfKafkaProducer, times(1)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));

        PowerMockito.verifyStatic(MessageUtils.class, times(1));
        MessageUtils.buildSendSpanContextByMessageProcessingIdMap(
                eq(messageAdapter), anyList(), any(TLOpenTelemetryClientVertxImpl.class));

        PowerMockito.verifyStatic(MessageUtils.class, never());
        MessageUtils.endSpan(
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TLOperation.class), any(TraceMessageOperationInformation.class), any());

        assertEquals(null, LocalOTelContextMap.get(lp));
    }

    /**
     * Mock s3 throttling error in preCommitHook and provided error when sending to SQS to test that messages will
     * be re-queued or skipped based on shouldSkip and that the appropriate metrics are incremented.
     * Will not increment retry count for any messages, all will only have 1 retry
     *
     * @param sqsError          Error to throw (wrapped in CompletionException) when sending messages to SQS.
     * @param shouldSkip        True if messages should be skipped after error sending to SQS, false if should requeue
     * @param expectedTagCounts Map of expected metric retry count tag value to count of messages.
     *                          Only applicable if shouldSkip is false
     */
    private void mockS3ThrottlingAndFailToSendSqs(Throwable sqsError, boolean shouldSkip,
                                                  Map<String, Integer> expectedTagCounts) {
        mockS3ThrottlingAndFailToSendSqs(sqsError, shouldSkip, expectedTagCounts, List.of(0));
    }

    /**
     * Mock s3 throttling error in preCommitHook and provided error when sending to SQS to test that messages will
     * be re-queued or skipped based on shouldSkip and that the appropriate metrics are incremented.
     *
     * @param sqsError          Error to throw (wrapped in CompletionException) when sending messages to SQS.
     * @param shouldSkip        True if messages should be skipped after error sending to SQS, false if should requeue
     * @param expectedTagCounts Map of expected metric retry count tag value to count of messages.
     *                          Only applicable if shouldSkip is false
     * @param retryCounts       List of retry counts to set on the mock message holders, not including this test's retry
     *                          These values are mapped by index to the message holder, defaulting to the first value
     *                          if this list is shorter than the number of mocked message holders.
     */
    private void mockS3ThrottlingAndFailToSendSqs(Throwable sqsError, boolean shouldSkip,
                                                  Map<String, Integer> expectedTagCounts,
                                                  List<Integer> retryCounts) {
        when(pipelineManager.handleSqsRateLimitError(anyList()))
                .thenReturn(Completable.error(new CompletionException(sqsError)));
        when(processor.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(getMockS3ThrottlingException()));
        for (int i = 0; i < BATCH_MAX_SIZE * 2 - 1; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            when(messageAdapter.getMessageLogger()).thenReturn(mock(ContextLogger.class));
            int retryCount = retryCounts.size() > i ? retryCounts.get(i) : retryCounts.get(retryCounts.get(0));
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, i % 2, messageAdapter, i, retryCount)
                    .withOutgoingMessages(getMockKafkaOutboundMessageWrappers(1)));
        }
        testIoScheduler.advanceTimeBy(2, TimeUnit.SECONDS);

        verify(processor, atLeastOnce()).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor, atLeastOnce()).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager).handleSqsRateLimitError(anyList());
        verify(counter).increment();

        LinkedMap<TopicPartition, ConcurrentLinkedDeque<MessageHolder>> processedMessageQueueByPartition =
                Whitebox.getInternalState(batchOffsetManager, "processedMessageQueueByPartition", BatchOffsetManager.class);
        ConcurrentLinkedDeque<MessageHolder> partition0 = processedMessageQueueByPartition.get(new TopicPartition(TOPIC, 0));
        ConcurrentLinkedDeque<MessageHolder> partition1 = processedMessageQueueByPartition.get(new TopicPartition(TOPIC, 1));
        AtomicInteger messagesReadyToCommit = Whitebox.getInternalState(batchOffsetManager, "messagesReadyToCommit", BatchOffsetManager.class);

        if (shouldSkip) {
            verify(sqsSendSkipCounter).increment(5.0);
            assertFalse(processedMessageQueueByPartition.isEmpty());
            assertEquals(4, messagesReadyToCommit.get());
            assertEquals(4, Optional.ofNullable(partition0).map(ConcurrentLinkedDeque::size).orElse(0)
                    + Optional.ofNullable(partition1).map(ConcurrentLinkedDeque::size).orElse(0));
            verify(mpfKafkaProducer, times(BATCH_MAX_SIZE)).publishKafkaMessage(publishMessageCaptor.capture());
            assertEquals(5, publishMessageCaptor.getAllValues().size());
        } else {
            assertEquals(2, processedMessageQueueByPartition.size());
            assertEquals(5, partition0.size());
            assertEquals(4, partition1.size());
            assertEquals(9, messagesReadyToCommit.get());
            expectedTagCounts.forEach((tag, count) -> {
                verify(metricRegistry).counter(ProcessingManager.class, SQS_SEND_MESSAGE_ERROR_RETRY_COUNTER,
                        Pair.of(SQS_SEND_MESSAGE_RETRY_COUNT_TAG, tag));
                verify(sqsSendRetryCounter, atLeastOnce()).increment(count);
            });
            verifyQueueIsInOrder(partition0);
            verifyQueueIsInOrder(partition1);
            verify(mpfKafkaProducer, never()).publishKafkaMessage(publishMessageCaptor.capture());
            assertEquals(0, publishMessageCaptor.getAllValues().size());
        }
    }

    /**
     * Verify that the given queue of messages ready to batch process are in ascending order by offset
     *
     * @param partition Queue of messages for the same partition whose order is being verified
     */
    private void verifyQueueIsInOrder(ConcurrentLinkedDeque<MessageHolder> partition) {
        long previousOffset = -1;
        for (MessageHolder messageHolder : partition) {
            long currentOffset = messageHolder.getConsumerRecord().offset();
            assertTrue(currentOffset > previousOffset);
            previousOffset = currentOffset;
        }
    }

    @Test
    public void testShutdown() {
        batchOffsetManager.init();

        verify(vertx, times(3)).setTimer(anyLong(), any(Handler.class));
        verify(vertx).setPeriodic(anyLong(), any(Handler.class));

        batchOffsetManager.shutdown().test().awaitCount(1).assertNoErrors();

        verify(vertx, times(4)).cancelTimer(anyLong());
        verify(mpfKafkaClient).closeKafkaConsumer();
    }

    private MessageAdapter mockAdapter(String mpId) {
        MessageAdapter messageAdapter = mock(MessageAdapter.class);
        when(messageAdapter.getMessageProcessingId()).thenReturn(mpId);
        when(messageAdapter.getMessageType()).thenReturn(MESSAGE_TYPE);
        when(messageAdapter.getMessageService()).thenReturn("test-app:messageService:v1");
        Message mockMessage = mock(Message.class);
        MessageContext mockContext = mock(MessageContext.class);
        HeadersInternalRequestHeaderV2 mockHeaders = mock(HeadersInternalRequestHeaderV2.class);
        when(mockHeaders.getLicensePlate()).thenReturn("lp-" + mpId);
        when(mockContext.getHeaders()).thenReturn(mockHeaders);
        when(mockMessage.getContext()).thenReturn(mockContext);
        when(messageAdapter.getMessage()).thenReturn(mockMessage);
        when(messageAdapter.getModuleContext()).thenReturn(mock(ModuleContext.class));
        return messageAdapter;
    }

    private MessageHolder getMessageHolder(String topic, int i, MessageAdapter messageAdapter) {
        return getMessageHolder(topic, i, messageAdapter, 0L);
    }

    private MessageHolder getMessageHolder(String topic, int i, MessageAdapter messageAdapter, long offset) {
        return MPFBaseUtil.getMessageHolder(topic, i, offset)
                .withHandlers(Set.of(processor))
                .withMessageAdapter(messageAdapter);
    }

    private MessageHolder getMessageHolder(String topic, int i, MessageAdapter messageAdapter, long offset,
                                           int retryCount) {
        MessageHolder messageHolder = getMessageHolder(topic, i, messageAdapter, offset);
        IntStream.range(0, retryCount).forEach(ign -> messageHolder.incrementCurrentRetryCount());
        return messageHolder;
    }

    private MessageHolder getMessageHolder(String topic, int i, MessageAdapter messageAdapter,
                                           DnpBaseMessageProcessorV2 processor2) {
        return MPFBaseUtil.getMessageHolder(topic, i)
                .withHandlers(Set.of(processor2))
                .withMessageAdapter(messageAdapter);
    }

    private MessageHolder getMessageHolder(int partition, MessageAdapter messageAdapter, int numOutgoingMessages) {
        return getMessageHolder(BatchOffsetManagerTest.TOPIC, partition, messageAdapter, 0L)
                .withOutgoingMessages(MPFBaseUtil.getMockKafkaOutboundMessageWrappers(numOutgoingMessages));
    }

    private KafkaOutboundMessageWrapper getTraceableOutboundMessageWrapper(String outgoingMpId, String s3MessageKey,
                                                                           String lp) {
        Message outgoingMessage = new Message()
                .withMessageProcessingId(outgoingMpId)
                .withMessageType(MESSAGE_TYPE)
                .withMessageService("test-app:messageService:v1")
                .withContext(new MessageContext().withHeaders(new HeadersInternalRequestHeaderV2()
                        .withLicensePlate(lp)
                        .withEnableTracing(true)));
        return KafkaOutboundMessageWrapper.builder()
                .withTopicName(TOPIC)
                .withKafkaMessageJson(Json.encode(outgoingMessage).get())
                .withMessageType(MESSAGE_TYPE)
                .withPauseDuration(0)
                .withCallingAppName("test-app")
                .withTotalMessageSize(100L)
                .withMessageSizeBucket("0.0 B - 10.0 KB")
                .withS3MessageKey(s3MessageKey)
                .build();
    }

    private KafkaOutboundMessageWrapper getInvalidOutboundMessageWrapper(String s3MessageKey) {
        return KafkaOutboundMessageWrapper.builder()
                .withTopicName(TOPIC)
                .withKafkaMessageJson("not-valid-json")
                .withMessageType(MESSAGE_TYPE)
                .withPauseDuration(0)
                .withCallingAppName("test-app")
                .withTotalMessageSize(100L)
                .withMessageSizeBucket("0.0 B - 10.0 KB")
                .withS3MessageKey(s3MessageKey)
                .build();
    }
}
