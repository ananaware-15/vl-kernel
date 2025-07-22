/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.exceptions.MPFWaitCycleException;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement.OffsetManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SimpleWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager.LOCK_EXPIRY_BUFFER_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getKafkaConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMessageHolder;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_S3_THROTTLING_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PROCESSOR_IDLE_TIMER;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertNotNull;
import static junit.framework.TestCase.assertNull;
import static junit.framework.TestCase.assertTrue;
import static junit.framework.TestCase.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Matchers.same;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFRedisClient.class, MPFConfigRetriever.class, TLMessagePipelineManager.class})
public class ProcessingManagerTest {

    public static final String TEST_TOPIC = "test-app.testTopic";
    private ContextLogger contextLogger;
    private ProcessingManager processingManager;
    private MPFController controller;
    private OffsetManager offsetManager;
    private BaseWorkQueueManager workQueueManager;
    private BaseWorkQueueManager sqsWorkQueueManager;
    private WorkClassification simpleWorkClassification;
    private MPFRedisClient mpfRedisClient;
    private MPFConfigRetriever mpfConfigRetriever;
    private DefaultMetricRegistry metricRegistry;
    private Timer processorIdleTimer;
    private ParallelConsumer parallelConsumerConfig;
    private final int defaultNumOfProcessors = 20;
    private final String consumerGroupName = "dummyConsumerGroup";
    private TestScheduler testScheduler;
    // Topic and record mocks
    private MessageHolder mockRecord;
    private MessageHolder mockRecord2;
    private MessageHolder mockRecord3;
    private MessageHolder mockSqsRecord;
    private TopicPartition tp0;
    private TopicPartition tp1;
    private TopicPartition tp2;
    private TopicPartition tp3;
    public final String CONSUMER_CLIENT_ID = "pc_no_consumer_id";
    public final String CONSUMER_BATCH_ID = "pc_no_batch_id";


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ProcessingManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", ProcessingManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        RxJavaPlugins.reset();

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(ProcessingManagerTest.class));
        controller = mock(MPFController.class);
        when(controller.processConsumerRecord(any(MessageHolder.class), eq(CONSUMER_CLIENT_ID), eq(CONSUMER_BATCH_ID))).thenReturn(Completable.complete());
        Counter s3ThrottlingCounter = mock(Counter.class);
        processorIdleTimer = mock(Timer.class);

        metricRegistry = mock(DefaultMetricRegistry.class);
        doReturn(processorIdleTimer).when(metricRegistry)
                .timer(any(Class.class), eq(PC_PROCESSOR_IDLE_TIMER), anyList());
        doReturn(s3ThrottlingCounter).when(metricRegistry)
                .counter(any(Class.class), eq(MESSAGE_S3_THROTTLING_ERROR_COUNTER), ArgumentMatchers.<Pair<String, String>>any());
        offsetManager = mock(OffsetManager.class);
        workQueueManager = mock(BaseWorkQueueManager.class);
        sqsWorkQueueManager = mock(BaseWorkQueueManager.class);
        when(sqsWorkQueueManager.takeRecord(any(WorkClassification.class))).thenReturn(Optional.empty());
        parallelConsumerConfig = new ParallelConsumer()
                .withProcessorPollingDelayMs(500)
                .withRedisPartitionLockTimeoutMs(30000)
                .withMaxMessageProcessingTimeInMins(2);
        processingManager = new ProcessingManager(controller, workQueueManager, sqsWorkQueueManager, offsetManager,
                parallelConsumerConfig, contextLogger,
                records -> Completable.complete(), metricRegistry, consumerGroupName);
        simpleWorkClassification = new WorkClassification(SimpleWorkQueueManager.SIMPLE_CLASS_NAME,
                defaultNumOfProcessors);

        mpfRedisClient = mock(MPFRedisClient.class);
        mockStatic(MPFRedisClient.class);
        when(MPFRedisClient.getInstance()).thenReturn(mpfRedisClient);
        when(mpfRedisClient.acquireRevokedPartitionLock(any(TopicPartition.class), anyString(), anyLong(), eq(contextLogger)))
                .thenReturn(Single.just(true));

        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        mockStatic(MPFConfigRetriever.class);
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(true);

        testScheduler = new TestScheduler();

        // Mock KafkaConsumerRecords
        tp0 = new TopicPartition(TEST_TOPIC, 0);
        tp1 = new TopicPartition(TEST_TOPIC, 1);
        tp2 = new TopicPartition(TEST_TOPIC, 2);
        tp3 = new TopicPartition(TEST_TOPIC, 3);
        mockRecord = MPFBaseUtil.getMessageHolder(TEST_TOPIC, 0);
        mockRecord2 = MPFBaseUtil.getMessageHolder(TEST_TOPIC, 1);
        mockRecord3 = MPFBaseUtil.getMessageHolder(TEST_TOPIC, 2);
        mockSqsRecord = getMessageHolder(TEST_TOPIC, 3, 1L, true, false);
    }

    @Test
    public void testCreateProcessors() {
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(500);

        Map<WorkClassification, List<Flowable<KafkaConsumerRecord<String, String>>>> processorMap = Whitebox
                .getInternalState(processingManager, "processors", ProcessingManager.class);
        assertNotNull(processorMap);
        assertEquals(1, processorMap.size());
        List<Flowable<KafkaConsumerRecord<String, String>>> simpleProcessors =
                processorMap.get(simpleWorkClassification);
        assertEquals(defaultNumOfProcessors, simpleProcessors.size());

        for (Flowable<KafkaConsumerRecord<String, String>> processor : simpleProcessors) {
            assertNotNull(processor);
        }

        // Ensure processors only created once
        String testClassification = "TestClass";
        processingManager.startProcessing(Set.of(new WorkClassification(testClassification, 20)));
        processorMap = Whitebox
                .getInternalState(processingManager, "processors", ProcessingManager.class);
        assertEquals(1, processorMap.size());
        assertNull(processorMap.get(testClassification));
    }

    @Test
    public void testCreateProcessorWithEmptyOptional() {
        when(workQueueManager.takeRecord(simpleWorkClassification)).thenReturn(Optional.empty());

        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(100);

        verify(workQueueManager, atLeast(1)).takeRecord(simpleWorkClassification);
        verify(controller, never()).processConsumerRecord(any(MessageHolder.class), eq(CONSUMER_CLIENT_ID), eq(CONSUMER_BATCH_ID));
    }

    @Test
    public void testShutdown() {
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        // Execute
        processingManager.shutdown();

        // Verify
        assertTrue(((AtomicBoolean) Whitebox.getInternalState(processingManager, "isShuttingDown")).get());
        assertTrue(((Map<?, ?>) Whitebox.getInternalState(processingManager, "processors")).isEmpty());
    }

    @Test
    public void testActivePartitionsManagement() throws Exception {
        ArgumentCaptor<MessageHolder> onCompletedProcessingCaptor = ArgumentCaptor.forClass(MessageHolder.class);
        // Mock KafkaConsumerRecord
        KafkaConsumerRecord<String, String> mockRecord = getKafkaConsumerRecord(TEST_TOPIC, 0);

        // Invoke processRecord method
        Completable result = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord);

        // Verify that the TopicPartition was added to activePartitions
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions");
        assertTrue(activePartitions.contains(new TopicPartition(TEST_TOPIC, 0)));

        result.doOnComplete(() -> {
            assertFalse(activePartitions.contains(new TopicPartition(TEST_TOPIC, 0)));
            verify(offsetManager).onCompletedProcessing(onCompletedProcessingCaptor.capture());
            verify(workQueueManager).onCompletedProcessing(mockRecord);
        }).test().awaitCount(1).assertNoErrors();

        assertEquals(mockRecord, onCompletedProcessingCaptor.getValue().getConsumerRecord());
    }

    @Test
    public void testRevokePartitions() throws Exception {
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        // Invoke processRecord method
        Completable result = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord.getConsumerRecord());
        // Verify that the TopicPartition was added to activePartitions
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions");
        assertTrue(activePartitions.contains(tp0));

        Completable result2 = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord2.getConsumerRecord());
        assertTrue(activePartitions.contains(tp1));
        assertFalse(activePartitions.contains(tp2));

        Completable result3 = Whitebox.invokeMethod(processingManager, "processRecord", mockSqsRecord.getConsumerRecord());
        assertTrue(activePartitions.contains(tp1));
        assertFalse(activePartitions.contains(tp2));
        assertFalse(activePartitions.contains(tp3));

        processingManager.partitionsRevoked(Set.of(tp0, tp1, tp2, tp3));
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp1, 1);
        verifyAcquireLock(tp2, 0);
        verifyAcquireLock(tp3, 0);

        // Verify that the TopicPartition was added to locked partition map
        Map<TopicPartition, Integer> partitionRefreshMap =
                Whitebox.getInternalState(processingManager, "revokedPartitionRefreshCountMap");
        assertEquals(2, partitionRefreshMap.size());
        assertEquals(0, partitionRefreshMap.get(tp0).longValue());
        assertEquals(0, partitionRefreshMap.get(tp1).longValue());
        assertNull(partitionRefreshMap.get(tp2));
        assertNull(partitionRefreshMap.get(tp3));

        result.doOnComplete(() -> {
            assertFalse(activePartitions.contains(tp0));
            assertTrue(activePartitions.contains(tp1));
            assertFalse(partitionRefreshMap.containsKey(tp0));
            assertTrue(partitionRefreshMap.containsKey(tp1));
            verify(offsetManager).onCompletedProcessing(mockRecord);
            verify(workQueueManager).onCompletedProcessing(mockRecord.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();

        result2.doOnComplete(() -> {
            assertFalse(activePartitions.contains(tp1));
            assertTrue(partitionRefreshMap.isEmpty());
            verify(offsetManager).onCompletedProcessing(mockRecord2);
            verify(workQueueManager).onCompletedProcessing(mockRecord2.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();

        result3.doOnComplete(() -> {
            assertTrue(partitionRefreshMap.isEmpty());
            verify(offsetManager).onCompletedProcessing(mockSqsRecord);
            verify(sqsWorkQueueManager).onCompletedProcessing(mockSqsRecord.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testRevokeOffsetManagerActivePartitionsPartitions() throws Exception {
        when(offsetManager.getActivePartitions()).thenReturn(Set.of(tp0, tp2));

        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions");
        assertTrue(activePartitions.isEmpty());

        processingManager.partitionsRevoked(Set.of(tp0, tp1, tp2));

        TestUtils.sleep(500);

        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp2, 1);
        verifyAcquireLock(tp1, 0);

        Map<TopicPartition, Integer> partitionRefreshMap =
                Whitebox.getInternalState(processingManager, "revokedPartitionRefreshCountMap");
        assertEquals(2, partitionRefreshMap.size());
        assertEquals(0, partitionRefreshMap.get(tp0).longValue());
        assertEquals(0, partitionRefreshMap.get(tp2).longValue());
    }

    @Test
    public void testRevokePartitionsNoRedis() throws Exception {
        ArgumentCaptor<MessageHolder> onCompletedProcessingCaptor = ArgumentCaptor.forClass(MessageHolder.class);
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(false);

        // Invoke processRecord method
        Completable result = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord.getConsumerRecord());
        // Verify that the TopicPartition was added to activePartitions
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions");
        assertTrue(activePartitions.contains(tp0));

        Completable result2 = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord2.getConsumerRecord());
        assertTrue(activePartitions.contains(tp1));
        assertFalse(activePartitions.contains(tp2));

        processingManager.partitionsRevoked(Set.of(tp0, tp1, tp2));
        Map<TopicPartition, Integer> partitionRefreshMap =
                Whitebox.getInternalState(processingManager, "revokedPartitionRefreshCountMap");
        assertTrue(partitionRefreshMap.isEmpty());

        verify(mpfRedisClient, never()).rxAcquireLockWithExpiry(anyString(), anyLong(), anyLong(), anyLong());

        result.doOnComplete(() -> {
            assertFalse(activePartitions.contains(tp0));
            assertTrue(activePartitions.contains(tp1));
            verify(offsetManager).onCompletedProcessing(onCompletedProcessingCaptor.capture());
            verify(workQueueManager).onCompletedProcessing(mockRecord.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();

        result2.doOnComplete(() -> {
            assertFalse(activePartitions.contains(tp1));
            verify(offsetManager, times(2)).onCompletedProcessing(onCompletedProcessingCaptor.capture());
            verify(workQueueManager).onCompletedProcessing(mockRecord2.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();
        List<MessageHolder> completedRecords = onCompletedProcessingCaptor.getAllValues();
        assertTrue(completedRecords.stream().anyMatch(holder -> mockRecord.getConsumerRecord().equals(holder.getConsumerRecord())));
        assertTrue(completedRecords.stream().anyMatch(holder -> mockRecord2.getConsumerRecord().equals(holder.getConsumerRecord())));
    }

    @Test
    public void testRevokePartitionsInitialErrorAcquiringLock() throws Exception {
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        when(mpfRedisClient.acquireRevokedPartitionLock(eq(tp0), eq(consumerGroupName), anyLong(), any(ContextLogger.class)))
                .thenReturn(Single.just(false));

        when(mpfRedisClient.acquireRevokedPartitionLock(eq(tp1), eq(consumerGroupName), anyLong(), any(ContextLogger.class)))
                .thenReturn(Single.just(false));

        // Invoke processRecord method
        Completable result = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord.getConsumerRecord());
        Completable result2 = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord2.getConsumerRecord());

        processingManager.partitionsRevoked(Set.of(tp0, tp1));
        testScheduler.advanceTimeBy(5, TimeUnit.SECONDS);
        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp1, 1);
        // Verify that the TopicPartitions were not added to locked partition map
        Map<TopicPartition, Integer> partitionRefreshMap =
                Whitebox.getInternalState(processingManager, "revokedPartitionRefreshCountMap");
        assertTrue(partitionRefreshMap.isEmpty());

        result.doOnComplete(() -> {
            verify(offsetManager).onCompletedProcessing(mockRecord);
            verify(workQueueManager).onCompletedProcessing(mockRecord.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();

        result2.doOnComplete(() -> {
            assertTrue(partitionRefreshMap.isEmpty());
            verify(offsetManager).onCompletedProcessing(mockRecord2);
            verify(workQueueManager).onCompletedProcessing(mockRecord2.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testRevokePartitionsRefreshLock() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        // Invoke processRecord method
        Completable result = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord.getConsumerRecord());
        Completable result2 = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord2.getConsumerRecord());
        Completable result3 = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord3.getConsumerRecord());
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions");

        processingManager.partitionsRevoked(Set.of(tp0, tp1));
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp1, 1);
        verifyAcquireLock(tp2, 0);

        // Verify that the TopicPartition was added to locked partition map
        Map<TopicPartition, Integer> partitionRefreshMap =
                Whitebox.getInternalState(processingManager, "revokedPartitionRefreshCountMap");
        assertEquals(2, partitionRefreshMap.size());
        assertEquals(0, partitionRefreshMap.get(tp0).longValue());
        assertEquals(0, partitionRefreshMap.get(tp1).longValue());
        assertFalse(partitionRefreshMap.containsKey(tp2));

        // Add buffer to allow observable interval iteration to execute
        // Revoke tp2 a cycle after tp0 and tp1
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 2);
        verifyAcquireLock(tp1, 2);
        verifyAcquireLock(tp2, 0);
        assertEquals(1, partitionRefreshMap.get(tp0).longValue());
        assertEquals(1, partitionRefreshMap.get(tp1).longValue());

        processingManager.partitionsRevoked(Set.of(tp2));
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyAcquireLock(tp2, 1);
        assertEquals(0, partitionRefreshMap.get(tp2).longValue());

        result.doOnComplete(() -> {
            verify(offsetManager).onCompletedProcessing(mockRecord);
            verify(workQueueManager).onCompletedProcessing(mockRecord.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();

        when(mpfRedisClient.acquireRevokedPartitionLock(eq(tp1), eq(consumerGroupName), anyLong(), any(ContextLogger.class)))
                .thenReturn(Single.just(false));
        // Lock doesn't need to be reacquired for tp0 since processing completed. Lock would be released by offset manager
        // Add more buffer to allow retries to complete
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 5000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 2);
        verifyAcquireLock(tp1, 3);
        verifyAcquireLock(tp2, 2);
        assertFalse(partitionRefreshMap.containsKey(tp0));
        assertFalse(partitionRefreshMap.containsKey(tp1));
        assertEquals(1, partitionRefreshMap.get(tp2).longValue());

        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 2);
        verifyAcquireLock(tp1, 3);
        verifyAcquireLock(tp2, 3);
        assertEquals(2, partitionRefreshMap.get(tp2).longValue());

        result2.doOnComplete(() -> {
            assertFalse(partitionRefreshMap.isEmpty());
            assertFalse(activePartitions.contains(tp1));
            assertTrue(activePartitions.contains(tp2));
            verify(offsetManager).onCompletedProcessing(mockRecord2);
            verify(workQueueManager).onCompletedProcessing(mockRecord2.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();
        // tp2 has reached maxRefreshCount of 3 (120/30 - 1), so is removed from refresh map
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs(), TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 2);
        verifyAcquireLock(tp1, 3);
        verifyAcquireLock(tp2, 4);
        assertTrue(partitionRefreshMap.isEmpty());

        // Max refresh count was exceeded, so lock is not acquired again for tp2
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs(), TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 2);
        verifyAcquireLock(tp1, 3);
        verifyAcquireLock(tp2, 4);
        assertTrue(partitionRefreshMap.isEmpty());

        result3.doOnComplete(() -> {
            assertTrue(partitionRefreshMap.isEmpty());
            assertTrue(activePartitions.isEmpty());
            verify(offsetManager).onCompletedProcessing(mockRecord2);
            verify(workQueueManager).onCompletedProcessing(mockRecord2.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testDisableRedisWhileRefreshingLock() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        // Invoke processRecord method
        Completable result = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord.getConsumerRecord());
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions");

        processingManager.partitionsRevoked(Set.of(tp0));
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyAcquireLock(tp0, 1);

        // Verify that the TopicPartition was added to locked partition map
        Map<TopicPartition, Integer> partitionRefreshMap =
                Whitebox.getInternalState(processingManager, "revokedPartitionRefreshCountMap");
        assertEquals(1, partitionRefreshMap.size());
        assertEquals(0, partitionRefreshMap.get(tp0).longValue());

        // Add buffer to allow observable interval iteration to execute
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 2);
        assertEquals(1, partitionRefreshMap.get(tp0).longValue());

        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 3);
        assertEquals(2, partitionRefreshMap.get(tp0).longValue());

        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(false);
        // Redis offset usage is disabled so will no longer try to acquire lock, though leaves map unchanged and unused.
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 3);
        assertEquals(2, partitionRefreshMap.get(tp0).longValue());
        assertTrue(activePartitions.contains(tp0));
        result.doOnComplete(() -> {
            assertTrue(activePartitions.isEmpty());
            verify(offsetManager).onCompletedProcessing(mockRecord);
            verify(workQueueManager).onCompletedProcessing(mockRecord.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPodShutdownWhileRefreshingLock() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        mockStatic(TLMessagePipelineManager.class);
        when(TLMessagePipelineManager.isPodShuttingDown()).thenReturn(false);

        // Invoke processRecord method
        Completable result = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord.getConsumerRecord());
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions");

        processingManager.partitionsRevoked(Set.of(tp0));
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyAcquireLock(tp0, 1);

        // Verify that the TopicPartition was added to locked partition map
        Map<TopicPartition, Integer> partitionRefreshMap =
                Whitebox.getInternalState(processingManager, "revokedPartitionRefreshCountMap");
        assertEquals(1, partitionRefreshMap.size());
        assertEquals(0, partitionRefreshMap.get(tp0).longValue());

        // Add buffer to allow observable interval iteration to execute
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 2);
        assertEquals(1, partitionRefreshMap.get(tp0).longValue());

        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 3);
        assertEquals(2, partitionRefreshMap.get(tp0).longValue());

        when(TLMessagePipelineManager.isPodShuttingDown()).thenReturn(true);
        // Pod is shutting down so will no longer try to acquire lock
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 3);
        assertEquals(2, partitionRefreshMap.get(tp0).longValue());
        assertTrue(activePartitions.contains(tp0));
        result.doOnComplete(() -> {
            assertTrue(activePartitions.isEmpty());
            verify(offsetManager).onCompletedProcessing(mockRecord);
            verify(workQueueManager).onCompletedProcessing(mockRecord.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testPipelineShutdownWhileRefreshingLock() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        // Invoke processRecord method
        Completable result = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord.getConsumerRecord());
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions");

        processingManager.partitionsRevoked(Set.of(tp0));
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verifyAcquireLock(tp0, 1);

        // Verify that the TopicPartition was added to locked partition map
        Map<TopicPartition, Integer> partitionRefreshMap =
                Whitebox.getInternalState(processingManager, "revokedPartitionRefreshCountMap");
        assertEquals(1, partitionRefreshMap.size());
        assertEquals(0, partitionRefreshMap.get(tp0).longValue());

        // Add buffer to allow observable interval iteration to execute
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 2);
        assertEquals(1, partitionRefreshMap.get(tp0).longValue());

        processingManager.shutdown();
        // Pipeline is shutting down, but pod isn't so will still try to acquire lock
        testScheduler.advanceTimeBy(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + 1000, TimeUnit.MILLISECONDS);
        verifyAcquireLock(tp0, 3);
        assertEquals(2, partitionRefreshMap.get(tp0).longValue());
        assertTrue(activePartitions.contains(tp0));
        result.doOnComplete(() -> {
            assertTrue(activePartitions.isEmpty());
            verify(offsetManager).onCompletedProcessing(mockRecord);
            verify(workQueueManager).onCompletedProcessing(mockRecord.getConsumerRecord());
        }).test().awaitCount(1).assertNoErrors();
    }

    /**
     * Verify number of times acquireLock has been called for partition.
     *
     * @param partition Partition for which lock has been acquired.
     * @param times     Number of times to verify that lock has attempted to be acquired.
     */
    private void verifyAcquireLock(TopicPartition partition, int times) {
        verify(mpfRedisClient, times(times)).acquireRevokedPartitionLock(eq(partition), eq(consumerGroupName),
                eq(parallelConsumerConfig.getRedisPartitionLockTimeoutMs() + LOCK_EXPIRY_BUFFER_MS),
                any(ContextLogger.class));
    }

    @Test
    public void testProcessing() {
        when(controller.processConsumerRecord(any(MessageHolder.class), eq(CONSUMER_CLIENT_ID), eq(CONSUMER_BATCH_ID)))
                .thenReturn(Completable.complete().delay(100, TimeUnit.MILLISECONDS));
        AtomicInteger count = new AtomicInteger(0);
        int numOfMessages = 500;
        when(workQueueManager.takeRecord(any(WorkClassification.class))).thenReturn(Optional.empty()).thenAnswer(invocation -> {
            assertTrue(20 >= ((Set<?>) Whitebox.getInternalState(processingManager, "activePartitions", ProcessingManager.class)).size());
            if (count.getAndIncrement() < numOfMessages) {
                return Optional.of(getKafkaConsumerRecord(TEST_TOPIC, count.get() % defaultNumOfProcessors));
            } else {
                return Optional.empty();
            }
        });
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        int iterations = 0;
        while (count.get() < numOfMessages) {
            iterations++;
            TestUtils.sleep(20);
            if (iterations > 300) fail("Too many iterations");
        }

        TestUtils.sleep(1000);

        verify(controller, times(numOfMessages)).processConsumerRecord(any(MessageHolder.class), eq(CONSUMER_CLIENT_ID), eq(CONSUMER_BATCH_ID));
        verify(offsetManager, times(numOfMessages)).onCompletedProcessing(any(MessageHolder.class));
        verify(workQueueManager, times(numOfMessages)).onCompletedProcessing(any(KafkaConsumerRecord.class));
        verify(processorIdleTimer, atLeastOnce()).record(anyLong(), any(TimeUnit.class));
    }

    @Test
    public void testSqsProcessesFirst() {
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());
        when(sqsWorkQueueManager.takeRecord(any(WorkClassification.class)))
                .thenReturn(Optional.of(mockSqsRecord.getConsumerRecord()))
                .thenReturn(Optional.of(mockSqsRecord.getConsumerRecord()))
                .thenReturn(Optional.empty());
        when(workQueueManager.takeRecord(any(WorkClassification.class)))
                .thenReturn(Optional.of(mockRecord.getConsumerRecord()))
                .thenReturn(Optional.empty());
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(1000);
        ArgumentCaptor<MessageHolder> recordCaptor = ArgumentCaptor.forClass(MessageHolder.class);
        verify(controller, times(3)).processConsumerRecord(recordCaptor.capture(), eq(CONSUMER_CLIENT_ID), eq(CONSUMER_BATCH_ID));
        verify(offsetManager, times(3)).onCompletedProcessing(any(MessageHolder.class));
        verify(workQueueManager, times(1)).onCompletedProcessing(any(KafkaConsumerRecord.class));
        verify(sqsWorkQueueManager, times(2)).onCompletedProcessing(any(KafkaConsumerRecord.class));
        List<MessageHolder> capturedRecords = recordCaptor.getAllValues();
        assertEquals(mockSqsRecord.getConsumerRecord(), capturedRecords.get(0).getConsumerRecord());
        assertEquals(mockSqsRecord.getConsumerRecord(), capturedRecords.get(1).getConsumerRecord());
        assertEquals(mockRecord.getConsumerRecord(), capturedRecords.get(2).getConsumerRecord());
    }

    @Test
    public void testProcessingError() {
        when(controller.processConsumerRecord(any(MessageHolder.class), eq(CONSUMER_CLIENT_ID), eq(CONSUMER_BATCH_ID)))
                .thenReturn(Completable.error(S3Exception.builder().build()));
        when(workQueueManager.takeRecord(any(WorkClassification.class)))
                .thenReturn(Optional.of(MPFBaseUtil.getMessageHolder(TEST_TOPIC, 0).getConsumerRecord()))
                .thenReturn(Optional.empty());
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.handleSqsRateLimitError(anyList())).thenReturn(Completable.complete());
        processingManager = new ProcessingManager(controller, workQueueManager, workQueueManager, offsetManager, parallelConsumerConfig, contextLogger,
                pipelineManager::handleSqsRateLimitError, metricRegistry, consumerGroupName);
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(1500);
        verify(pipelineManager, atLeastOnce()).handleSqsRateLimitError(anyList());
        verify(processorIdleTimer, never()).record(anyLong(), any(TimeUnit.class));
    }

    @Test
    public void testDoOnErrorAndDoFinallyLogsOnProcessors() throws InterruptedException {
        RuntimeException throwable = new RuntimeException("simulated error");
        when(workQueueManager.takeRecord(any())).thenThrow(throwable);

        processingManager.startProcessing(Set.of(simpleWorkClassification));

        Thread.sleep(100);

        String expectedErrorLogMessage = String.format(
                "Processor for [%s] failed with error",
                simpleWorkClassification.getWorkClassification()
        );

        // Verify that the error log message from doOnError was written
        verify(contextLogger, times(defaultNumOfProcessors)).error(
                eq(expectedErrorLogMessage),
                same(throwable)
        );

        String expectedFinalLogMessage = String.format(
                "Processor for [%s] terminated",
                simpleWorkClassification.getWorkClassification()
        );

        // Verify that the log message from doFinally was written
        verify(contextLogger, times(defaultNumOfProcessors)).info(eq(expectedFinalLogMessage));
    }

    @Test
    public void testProcessingErrorBackoffFunctionError() {
        ArgumentCaptor<MessageHolder> onCompledtedProcessingCaptor = ArgumentCaptor.forClass(MessageHolder.class);
        when(controller.processConsumerRecord(any(MessageHolder.class), eq(CONSUMER_CLIENT_ID), eq(CONSUMER_BATCH_ID)))
                .thenReturn(Completable.error(S3Exception.builder().build()));
        KafkaConsumerRecord<String, String> record = getKafkaConsumerRecord(TEST_TOPIC, 0);
        when(workQueueManager.takeRecord(any(WorkClassification.class)))
                .thenReturn(Optional.of(record))
                .thenReturn(Optional.empty());
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.handleSqsRateLimitError(anyList())).thenReturn(Completable.error(SqsException.builder().build()));
        processingManager = new ProcessingManager(controller, workQueueManager, workQueueManager, offsetManager, parallelConsumerConfig, contextLogger,
                pipelineManager::handleSqsRateLimitError, metricRegistry, consumerGroupName);
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(2000);
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions", ProcessingManager.class);
        assertFalse(activePartitions.contains(new TopicPartition(TEST_TOPIC, 0)));
        verify(pipelineManager).handleSqsRateLimitError(anyList());
        verify(offsetManager).onCompletedProcessing(onCompledtedProcessingCaptor.capture());
        verify(workQueueManager).onCompletedProcessing(eq(record));
        assertEquals(record, onCompledtedProcessingCaptor.getValue().getConsumerRecord());
    }

    @Test
    public void testProcessingWaitCycleError() {
        when(controller.processConsumerRecord(any(MessageHolder.class), eq(CONSUMER_CLIENT_ID), eq(CONSUMER_BATCH_ID)))
                .thenReturn(Completable.error(new MPFWaitCycleException("Not enough memory")));
        MessageHolder record = MPFBaseUtil.getMessageHolder(TEST_TOPIC, 0);
        when(workQueueManager.takeRecord(any(WorkClassification.class)))
                .thenReturn(Optional.of(record.getConsumerRecord()))
                .thenReturn(Optional.empty());
        AtomicBoolean invoked = new AtomicBoolean(false);
        processingManager = new ProcessingManager(controller, workQueueManager, workQueueManager, offsetManager, parallelConsumerConfig, contextLogger,
                records -> Completable.fromAction(() -> invoked.set(true)), metricRegistry, consumerGroupName);
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(1000);
        assertFalse(invoked.get());
        verify(workQueueManager).onThrottledProcessing(eq(record.getConsumerRecord()));
        verify(workQueueManager, never()).onCompletedProcessing(eq(record.getConsumerRecord()));
        verify(offsetManager, never()).onCompletedProcessing(eq(record));
    }

    @Test
    public void testSqsProcessingWaitCycleError() {
        when(controller.processConsumerRecord(any(MessageHolder.class), eq(CONSUMER_CLIENT_ID), eq(CONSUMER_BATCH_ID)))
                .thenReturn(Completable.error(new MPFWaitCycleException("Not enough memory")));
        MessageHolder record = getMessageHolder(TEST_TOPIC, 0, 0L, true, false);
        when(sqsWorkQueueManager.takeRecord(any(WorkClassification.class)))
                .thenReturn(Optional.of(record.getConsumerRecord()))
                .thenReturn(Optional.empty());
        AtomicBoolean invoked = new AtomicBoolean(false);
        processingManager = new ProcessingManager(controller, workQueueManager, sqsWorkQueueManager, offsetManager, parallelConsumerConfig, contextLogger,
                records -> Completable.fromAction(() -> invoked.set(true)), metricRegistry, consumerGroupName);
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(1000);
        assertFalse(invoked.get());
        verify(sqsWorkQueueManager).onThrottledProcessing(eq(record.getConsumerRecord()));
        verify(sqsWorkQueueManager, never()).onCompletedProcessing(eq(record.getConsumerRecord()));
        verify(offsetManager, never()).onCompletedProcessing(eq(record));
    }
}