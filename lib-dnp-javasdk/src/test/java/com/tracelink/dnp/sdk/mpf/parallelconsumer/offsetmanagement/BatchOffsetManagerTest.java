/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderProcessorRxV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpNotificationProcessorRxV2;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MPFKafkaClient;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.DistributionSummary;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.Handler;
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
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockS3ThrottlingException;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_KAFKA_COMMIT_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_REDIS_COMMIT_SIZE;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.spy;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFConfigRetriever.class})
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
    private DefaultMetricRegistry metricRegistry;
    private DistributionSummary summary;
    private Vertx vertx;
    private TLMessagePipelineManager pipelineManager;
    private ContextLogger logger;
    private MPFConfigRetriever mpfConfigRetriever;
    private DnpNotificationProcessorRxV2 processor;
    private DnpContextRx context;
    private ArgumentCaptor<List<Pair<String, String>>> preCommitHookCaptor;
    private static TestScheduler testScheduler;
    private static int TIME_TO_SLEEP = 2400;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", BatchOffsetManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        testScheduler = new TestScheduler();
        RxJavaPlugins.setComputationSchedulerHandler(s -> testScheduler);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", BatchOffsetManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        preCommitHookCaptor = ArgumentCaptor.forClass(List.class);

        mpfRedisClient = mock(MPFRedisClient.class);
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFRedisClient.class, "INSTANCE", mpfRedisClient, true));
        when(mpfRedisClient.rxSetMultipleHashFields(anyString(), anyMap())).thenReturn(Completable.complete());

        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFConfigRetriever.class, "INSTANCE", mpfConfigRetriever, true));
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(true);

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

        logger = UnitTestUtils.createUnitTestLogger(this.getClass());

        vertx = mock(Vertx.class);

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

        summary = mock(DistributionSummary.class);

        metricRegistry = mock(DefaultMetricRegistry.class);
        when(metricRegistry.summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList()))
                .thenReturn(summary);
        when(metricRegistry.summary(any(Class.class), eq(PC_REDIS_COMMIT_SIZE), anyList()))
                .thenReturn(summary);

        batchOffsetManager = spy(new BatchOffsetManager(messagePipeline, mpfKafkaClient, metricRegistry));

        context = mock(DnpContextRx.class);

        processor = mock(DnpNotificationProcessorRxV2.class);
        when(processor.buildTlContextForPreCommitHook(any(DnpContextBuilder.BuilderType.class),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class)))
                .thenReturn(Single.just(context));
        when(processor.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.complete());
        when(processor.getBuilderType()).thenReturn(DnpContextBuilder.BuilderType.RX);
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

        LinkedMap<TopicPartition, ConcurrentLinkedQueue<MessageHolder>> processedMessageQueueByPartition =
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
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            mpIdMsgTypePairs.add(Pair.of(mpId, MESSAGE_TYPE));
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, i, messageAdapter));
        }

        TestUtils.sleep(2000);

        verify(processor).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
        verify(messagePipeline, never()).pauseAllConsumers(any());
        List<Pair<String, String>> captured = preCommitHookCaptor.getValue();
        assertTrue(captured.containsAll(mpIdMsgTypePairs));
        Map<TopicPartition, Long> offsetTracker = Whitebox.getInternalState(batchOffsetManager, "offsetTracker", OffsetManager.class);
        assertEquals(BATCH_MAX_SIZE, offsetTracker.values().size());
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
            DnpBaseMessageProcessorV2 processorToUse;
            if (i % 2 == 0) {
                processorToUse = processor;
                mpIdMsgTypePairs.add(Pair.of(mpId, MESSAGE_TYPE));
            } else {
                processorToUse = processor2;
                mpIdMsgTypePairs2.add(Pair.of(mpId, MESSAGE_TYPE));
            }
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, i, messageAdapter, processorToUse));
        }

        TestUtils.sleep(1000);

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

        TestUtils.sleep(1000);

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

        // Verify that consumers are paused
        verify(messagePipeline, atLeastOnce()).pauseAllConsumers(eq(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE));
        AtomicBoolean isPausedForBackpressure = Whitebox.getInternalState(batchOffsetManager, "isPausedForBackpressure");
        assertFalse(isPausedForBackpressure.get());

        TestUtils.sleep(1000);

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

        TestUtils.sleep(1000);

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

        TestUtils.sleep(1000);

        verify(messagePipeline).resumeAllConsumers(eq(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE));
        assertTrue(((AtomicBoolean) Whitebox.getInternalState(batchOffsetManager, "isPausedForBackpressure", BatchOffsetManager.class)).get());

        timerHandler.handle(1L);

        TestUtils.sleep(1000);

        verify(messagePipeline, times(2)).resumeAllConsumers(eq(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE));
        assertFalse(((AtomicBoolean) Whitebox.getInternalState(batchOffsetManager, "isPausedForBackpressure", BatchOffsetManager.class)).get());
    }

    @Test
    public void testExceptionInPreCommitHook() {
        when(processor.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(new RetryableException("Error in pre commit hook")));
        List<Pair<String, String>> mpIdMsgTypePairs = new ArrayList<>();
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            mpIdMsgTypePairs.add(Pair.of(mpId, MESSAGE_TYPE));
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, i, messageAdapter));
        }

        TestUtils.sleep(2000);

        verify(processor, atLeastOnce()).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor, atLeastOnce()).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
    }

    @Test
    public void tests3ThrottlingExceptionInPreCommitHook() {
        when(processor.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(getMockS3ThrottlingException()));
        List<Pair<String, String>> mpIdMsgTypePairs = new ArrayList<>();
        for (int i = 0; i < BATCH_MAX_SIZE; i++) {
            String mpId = "mpId-" + i;
            MessageAdapter messageAdapter = mockAdapter(mpId);
            mpIdMsgTypePairs.add(Pair.of(mpId, MESSAGE_TYPE));
            batchOffsetManager.onCompletedProcessing(getMessageHolder(TOPIC, i, messageAdapter));
        }

        TestUtils.sleep(2000);

        verify(processor, atLeastOnce()).buildTlContextForPreCommitHook(eq(DnpContextBuilder.BuilderType.RX),
                any(MPFContextReqsCarrier.class), any(ContextLogger.class));
        verify(processor, atLeastOnce()).preCommitHook(eq(context), preCommitHookCaptor.capture());
        verify(pipelineManager).handleSqsRateLimitError(anyList());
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
        return messageAdapter;
    }

    private MessageHolder getMessageHolder(String topic, int i, MessageAdapter messageAdapter) {
        return MPFBaseUtil.getMessageHolder(topic, i)
                .withHandlers(Set.of(processor))
                .withMessageAdapter(messageAdapter);
    }

    private MessageHolder getMessageHolder(String topic, int i, MessageAdapter messageAdapter,
                                           DnpBaseMessageProcessorV2 processor2) {
        return MPFBaseUtil.getMessageHolder(topic, i)
                .withHandlers(Set.of(processor2))
                .withMessageAdapter(messageAdapter);
    }
}
