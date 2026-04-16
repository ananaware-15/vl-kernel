/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.SqsPartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SimpleWorkQueueManager.SIMPLE_CLASS_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.verifyPrivate;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({BaseWorkQueueManager.class, MessageUtils.class})
public class BaseWorkQueueManagerTest {

    public static final String TOPIC_NAME = "work-queue.topic";
    public static final String TOPIC_NAME_2 = "second-work-queue.topic";
    public static final long PERIODIC_STATE_LOGGER_TIMER_ID = 99L;
    private int waitCycleInterval;
    private ParallelConsumer parallelConsumerConfig;
    private String consumerGroupName;
    private SimpleWorkQueueManager workQueueManager;
    private SimpleWorkQueueManager sqsWorkQueueManager;
    private PartitionQueueManager partitionQueueManager;
    private SqsPartitionQueueManager sqsPartitionQueueManager;
    private BaseWorkQueueManager spiedWorkQueueManager;
    private BaseWorkQueueManager spiedSqsWorkQueueManager;
    private ContextLogger logger;
    private Vertx vertx;
    private DefaultMetricRegistry metricRegistry;
    private MPFRedisClient mpfRedisClient;
    private MPFConfigRetriever mpfConfigRetriever;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", BaseWorkQueueManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", BaseWorkQueueManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        RxJavaPlugins.reset();
        vertx = mock(Vertx.class);
        when(vertx.setPeriodic(eq(TimeUnit.MINUTES.toMillis(1)), any())).thenReturn(PERIODIC_STATE_LOGGER_TIMER_ID);
        logger = spy(UnitTestUtils.createUnitTestLogger(BaseWorkQueueManagerTest.class));
        metricRegistry = Mockito.mock(DefaultMetricRegistry.class);
        waitCycleInterval = 5000;
        consumerGroupName = "workQueue:pipeline";
        partitionQueueManager = mock(PartitionQueueManager.class);
        when(partitionQueueManager.getConsumerGroupName()).thenReturn("app:pipeline");
        when(partitionQueueManager.seekToLatestOffsets(anySet())).thenReturn(Completable.complete());
        when(partitionQueueManager.getConsumerGroupName()).thenReturn(consumerGroupName);

        sqsPartitionQueueManager = mock(SqsPartitionQueueManager.class);
        when(sqsPartitionQueueManager.getConsumerGroupName()).thenReturn("app:pipeline");
        when(sqsPartitionQueueManager.seekToLatestOffsets(anySet())).thenReturn(Completable.complete());
        when(sqsPartitionQueueManager.getConsumerGroupName()).thenReturn(consumerGroupName);

        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(true);
        MPFConfigRetriever.setInstance(mpfConfigRetriever);

        mpfRedisClient = mock(MPFRedisClient.class);
        when(mpfRedisClient.acquireAssignedPartitionLock(any(TopicPartition.class), anyString(), anyLong()))
                .thenReturn(Single.just(true));
        when(mpfRedisClient.releaseAssignedPartitionLock(any(TopicPartition.class), anyString()))
                .thenReturn(Completable.complete());
        MPFRedisClient.setInstance(mpfRedisClient);

        parallelConsumerConfig = new ParallelConsumer()
                .withWorkQueuePollingDelayMs(500)
                .withRedisPartitionLockPollingIntervalMs(5000)
                .withRedisPartitionLockTimeoutMs(30000)
                .withWaitCycleInterval(waitCycleInterval)
                .withMaxMessageProcessingTimeInMins(2);
        workQueueManager = new SimpleWorkQueueManager(partitionQueueManager, 10, parallelConsumerConfig, metricRegistry, vertx, logger);
        spiedWorkQueueManager = spy(workQueueManager);

        sqsWorkQueueManager = new SimpleWorkQueueManager(sqsPartitionQueueManager, 10, parallelConsumerConfig, metricRegistry, vertx, logger);
        spiedSqsWorkQueueManager = spy(sqsWorkQueueManager);
    }

    @Test
    public void testAssignPartitionsUpdatesLockedPartitions() throws Exception {
        Set<TopicPartition> topicPartitions = Set.of(
                new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)
        );

        spiedWorkQueueManager.assignPartitions(topicPartitions);

        Map<TopicPartition, Long> lockedPartitions = Whitebox.getInternalState(workQueueManager, "lockedPartitionToAssignmentTimeMap");
        assertEquals(topicPartitions.size(), lockedPartitions.size());
        assertTrue(topicPartitions.stream().allMatch(lockedPartitions::containsKey));

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(workQueueManager, "partitionsNotProcessing");
        assertTrue(partitionsNotProcessing.isEmpty());

        verifyPrivate(spiedWorkQueueManager).invoke("pollLockedPartitions");
        verifyPrivate(spiedWorkQueueManager, never()).invoke("pollPartitionsNotProcessing");
    }

    @Test
    public void testAssignPartitionsNoRedisUpdatesPartitionsNotProcessing() throws Exception {
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(false);
        Set<TopicPartition> topicPartitions = Set.of(
                new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)
        );

        spiedWorkQueueManager.assignPartitions(topicPartitions);

        Map<TopicPartition, Long> lockedPartitions = Whitebox.getInternalState(workQueueManager, "lockedPartitionToAssignmentTimeMap");
        assertTrue(lockedPartitions.isEmpty());

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(workQueueManager, "partitionsNotProcessing");
        assertEquals(topicPartitions.size(), partitionsNotProcessing.size());
        assertTrue(partitionsNotProcessing.containsAll(topicPartitions));

        verifyPrivate(spiedWorkQueueManager, never()).invoke("pollLockedPartitions");
        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
    }

    @Test
    public void testAssignPartitionsSqsWorkQueueUpdatesPartitionsNotProcessing() throws Exception {
        Set<TopicPartition> topicPartitions = Set.of(
                new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)
        );

        spiedSqsWorkQueueManager.assignPartitions(topicPartitions);

        Map<TopicPartition, Long> lockedPartitions = Whitebox.getInternalState(sqsWorkQueueManager, "lockedPartitionToAssignmentTimeMap");
        assertTrue(lockedPartitions.isEmpty());

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(sqsWorkQueueManager, "partitionsNotProcessing");
        assertEquals(topicPartitions.size(), partitionsNotProcessing.size());
        assertTrue(partitionsNotProcessing.containsAll(topicPartitions));

        verifyPrivate(spiedSqsWorkQueueManager, never()).invoke("pollLockedPartitions");
        verifyPrivate(spiedSqsWorkQueueManager).invoke("pollPartitionsNotProcessing");
    }

    @Test
    public void testPollLockedPartitionsUnableToAcquireLock() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        when(mpfRedisClient.acquireAssignedPartitionLock(any(TopicPartition.class), anyString(), anyLong()))
                .thenReturn(Single.just(false));
        TopicPartition t1p0 = new TopicPartition("topic1", 0);
        TopicPartition t2p1 = new TopicPartition("topic2", 1);
        Set<TopicPartition> topicPartitions = Set.of(t1p0, t2p1);
        spiedWorkQueueManager.assignPartitions(topicPartitions);

        Map<TopicPartition, Long> lockedPartitions = Whitebox.getInternalState(spiedWorkQueueManager, "lockedPartitionToAssignmentTimeMap");
        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");

        testScheduler.advanceTimeBy(6, TimeUnit.SECONDS);
        assertEquals(2, lockedPartitions.size());
        spiedWorkQueueManager.partitionsRevoked(Set.of(t1p0));
        assertEquals(1, lockedPartitions.size());

        testScheduler.advanceTimeBy(10, TimeUnit.SECONDS);
        assertEquals(1, lockedPartitions.size());
        assertTrue(lockedPartitions.containsKey(t2p1));
        assertTrue(partitionsNotProcessing.isEmpty());

        verify(mpfRedisClient, times(1)).acquireAssignedPartitionLock(eq(t1p0), eq(consumerGroupName),
                eq(parallelConsumerConfig.getRedisPartitionLockTimeoutMs().longValue()));
        verify(mpfRedisClient, times(3)).acquireAssignedPartitionLock(eq(t2p1), eq(consumerGroupName),
                eq(parallelConsumerConfig.getRedisPartitionLockTimeoutMs().longValue()));
        verify(mpfRedisClient, never()).releaseAssignedPartitionLock(any(TopicPartition.class), anyString());
        verify(mpfRedisClient, never()).releaseRevokedPartitionLock(any(TopicPartition.class), anyString(), any(ContextLogger.class));
        verifyPrivate(spiedWorkQueueManager, never()).invoke("pollPartitionsNotProcessing");
        verifyPrivate(spiedWorkQueueManager).invoke("pollLockedPartitions");
        verify(vertx, never()).setTimer(anyLong(), any(Handler.class));
    }

    @Test
    public void testPollLockedPartitionsUntilProcessingTimeout() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        mockStatic(MessageUtils.class);
        when(MessageUtils.getTimeNow()).thenAnswer(inv -> testScheduler.now(TimeUnit.MILLISECONDS));
        when(mpfRedisClient.acquireAssignedPartitionLock(any(TopicPartition.class), anyString(), anyLong()))
                .thenReturn(Single.just(false));

        TopicPartition t1p0 = new TopicPartition("topic1", 0);
        TopicPartition t2p1 = new TopicPartition("topic2", 1);
        when(mpfRedisClient.acquireAssignedPartitionLock(eq(t1p0), anyString(), anyLong()))
                .thenReturn(Single.just(false))
                .thenReturn(Single.just(false))
                .thenReturn(Single.just(true));
        Set<TopicPartition> topicPartitions = Set.of(t1p0, t2p1);
        parallelConsumerConfig.withWorkQueuePollingDelayMs(10)
                .withWaitCycleInterval(1000)
                .withRedisPartitionLockPollingIntervalMs(11000)
                .withMaxMessageProcessingTimeInMins(1);
        spiedWorkQueueManager = spy(new SimpleWorkQueueManager(partitionQueueManager, 2,
                parallelConsumerConfig, metricRegistry, vertx, logger));
        spiedWorkQueueManager.assignPartitions(topicPartitions);

        Map<TopicPartition, Long> lockedPartitions = Whitebox.getInternalState(spiedWorkQueueManager, "lockedPartitionToAssignmentTimeMap");
        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");

        testScheduler.advanceTimeBy(40, TimeUnit.SECONDS);
        assertEquals(1 , lockedPartitions.size());
        assertTrue(lockedPartitions.containsKey(t2p1));
        assertEquals(1, partitionsNotProcessing.size());
        assertTrue(partitionsNotProcessing.contains(t1p0));

        testScheduler.advanceTimeBy(40, TimeUnit.SECONDS);
        assertTrue(lockedPartitions.isEmpty());
        assertTrue(partitionsNotProcessing.containsAll(topicPartitions));
        assertEquals(topicPartitions.size(), partitionsNotProcessing.size());

        verify(mpfRedisClient, times(3)).acquireAssignedPartitionLock(eq(t1p0), eq(consumerGroupName),
                eq(parallelConsumerConfig.getRedisPartitionLockTimeoutMs().longValue()));
        verify(mpfRedisClient, times(6)).acquireAssignedPartitionLock(eq(t2p1), eq(consumerGroupName),
                eq(parallelConsumerConfig.getRedisPartitionLockTimeoutMs().longValue()));
        verify(mpfRedisClient).releaseAssignedPartitionLock(eq(t1p0), anyString());
        verify(mpfRedisClient).releaseAssignedPartitionLock(eq(t2p1), anyString());
        verify(mpfRedisClient, never()).releaseRevokedPartitionLock(any(TopicPartition.class), anyString(), any(ContextLogger.class));
        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
        verifyPrivate(spiedWorkQueueManager, atLeast(2)).invoke("isPartitionPollingPaused");
        verifyPrivate(spiedWorkQueueManager).invoke("pollLockedPartitions");
        verify(vertx, never()).setTimer(anyLong(), any(Handler.class));
    }

    @Test
    public void testPollLockedPartitionsUntilRedisDisabled() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        when(mpfConfigRetriever.useRedisOffsetManagement())
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(true)
                .thenReturn(false);

        when(mpfRedisClient.acquireAssignedPartitionLock(any(TopicPartition.class), anyString(), anyLong()))
                .thenReturn(Single.just(false));
        TopicPartition t1p0 = new TopicPartition("topic1", 0);
        TopicPartition t2p1 = new TopicPartition("topic2", 1);
        Set<TopicPartition> topicPartitions = Set.of(t1p0, t2p1);
        spiedWorkQueueManager.assignPartitions(topicPartitions);

        testScheduler.advanceTimeBy(16, TimeUnit.SECONDS);

        Map<TopicPartition, Long> lockedPartitions = Whitebox.getInternalState(spiedWorkQueueManager, "lockedPartitionToAssignmentTimeMap");
        assertTrue(lockedPartitions.isEmpty());

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertEquals(topicPartitions.size(), partitionsNotProcessing.size());
        assertTrue(partitionsNotProcessing.containsAll(topicPartitions));

        verify(mpfRedisClient, times(2)).acquireAssignedPartitionLock(eq(t1p0), eq(consumerGroupName),
                eq(parallelConsumerConfig.getRedisPartitionLockTimeoutMs().longValue()));
        verify(mpfRedisClient, times(2)).acquireAssignedPartitionLock(eq(t2p1), eq(consumerGroupName),
                eq(parallelConsumerConfig.getRedisPartitionLockTimeoutMs().longValue()));
        verify(mpfRedisClient, never()).releaseAssignedPartitionLock(any(TopicPartition.class), anyString());
        verify(mpfRedisClient, never()).releaseRevokedPartitionLock(any(TopicPartition.class), anyString(), any(ContextLogger.class));
        verify(partitionQueueManager, never()).seekToLatestOffsets(anySet());
        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
        verifyPrivate(spiedWorkQueueManager).invoke("pollLockedPartitions");
        verify(vertx, never()).setTimer(eq(100L), any(Handler.class));
    }

    @Test
    public void testPollLockedPartitions_noLockedPartitions_pollingStillContinues() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        when(mpfRedisClient.acquireAssignedPartitionLock(any(TopicPartition.class), anyString(), anyLong()))
                .thenReturn(Single.just(false));
        TopicPartition t1p0 = new TopicPartition("topic1", 0);
        Set<TopicPartition> topicPartitions = Set.of(t1p0);
        spiedWorkQueueManager.assignPartitions(topicPartitions);

        Map<TopicPartition, Long> lockedPartitions = Whitebox.getInternalState(spiedWorkQueueManager, "lockedPartitionToAssignmentTimeMap");

        testScheduler.advanceTimeBy(6, TimeUnit.SECONDS);
        assertEquals(1, lockedPartitions.size());

        spiedWorkQueueManager.partitionsRevoked(Set.of(t1p0));

        assertTrue(lockedPartitions.isEmpty());
        testScheduler.advanceTimeBy(20, TimeUnit.SECONDS);
        assertTrue(lockedPartitions.isEmpty());

        // Verify that polling did not stop because lockedPartitionToAssignmentTimeMap became empty
        verifyPrivate(spiedWorkQueueManager, times(5)).invoke("acquirePartitionLocksAndSeek");

        verify(mpfRedisClient, times(1)).acquireAssignedPartitionLock(eq(t1p0), eq(consumerGroupName),
                eq(parallelConsumerConfig.getRedisPartitionLockTimeoutMs().longValue()));
        verify(mpfRedisClient, never()).releaseAssignedPartitionLock(any(TopicPartition.class), anyString());
        verify(mpfRedisClient, never()).releaseRevokedPartitionLock(any(TopicPartition.class), anyString(), any(ContextLogger.class));

        // verifying if normal behavior still expected after partitions get assigned again and values are added to lockedPartitionToAssignmentTimeMap
        spiedWorkQueueManager.assignPartitions(topicPartitions);
        lockedPartitions = Whitebox.getInternalState(spiedWorkQueueManager, "lockedPartitionToAssignmentTimeMap");

        testScheduler.advanceTimeBy(6, TimeUnit.SECONDS);
        assertEquals(1, lockedPartitions.size());

        verifyPrivate(spiedWorkQueueManager, times(6)).invoke("acquirePartitionLocksAndSeek");

        verify(mpfRedisClient, times(2)).acquireAssignedPartitionLock(eq(t1p0), eq(consumerGroupName),
                eq(parallelConsumerConfig.getRedisPartitionLockTimeoutMs().longValue()));
        verify(mpfRedisClient, never()).releaseAssignedPartitionLock(any(TopicPartition.class), anyString());
        verify(mpfRedisClient, never()).releaseRevokedPartitionLock(any(TopicPartition.class), anyString(), any(ContextLogger.class));

        verifyPrivate(spiedWorkQueueManager, times(1)).invoke("pollLockedPartitions");
        verify(vertx, never()).setTimer(anyLong(), any(Handler.class));
    }

    @Test
    public void testPollLockedPartitionsError() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        when(partitionQueueManager.seekToLatestOffsets(anySet()))
                .thenReturn(Completable.error(new RuntimeException("Error while polling locked partitions")));
        when(mpfRedisClient.acquireAssignedPartitionLock(any(TopicPartition.class), anyString(), anyLong()))
                .thenReturn(Single.just(true));
        Set<TopicPartition> topicPartitions = Set.of(
                new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)
        );
        parallelConsumerConfig.withWorkQueuePollingDelayMs(10)
                .withWaitCycleInterval(1000)
                .withRedisPartitionLockPollingIntervalMs(20);
        spiedWorkQueueManager = spy(new SimpleWorkQueueManager(partitionQueueManager, 2,
                parallelConsumerConfig, metricRegistry, vertx, logger));
        spiedWorkQueueManager.assignPartitions(topicPartitions);

        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);

        Map<TopicPartition, Long> lockedPartitions = Whitebox.getInternalState(spiedWorkQueueManager, "lockedPartitionToAssignmentTimeMap");
        assertEquals(topicPartitions.size(), lockedPartitions.size());
        assertTrue(topicPartitions.stream().allMatch(lockedPartitions::containsKey));

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertTrue(partitionsNotProcessing.isEmpty());

        verifyPrivate(spiedWorkQueueManager, never()).invoke("pollPartitionsNotProcessing");
        verifyPrivate(spiedWorkQueueManager).invoke("pollLockedPartitions");
        verify(vertx).setTimer(eq(100L), any(Handler.class));
    }

    @Test
    public void testPollPartitionsNotProcessing_noPartitionsNotProcessing_pollingStillContinues() throws Exception {
        ContextLogger spiedLogger = spy(UnitTestUtils.createUnitTestLogger(BaseWorkQueueManagerTest.class));
        BaseWorkQueueManager spiedWorkQueueManagerWithSpiedLogger = spy(new SimpleWorkQueueManager(
                partitionQueueManager, 10, parallelConsumerConfig, metricRegistry, vertx, spiedLogger));

        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        Set<TopicPartition> assignedPartitions = Set.of(
                new TopicPartition(TOPIC_NAME, 0));
        spiedWorkQueueManagerWithSpiedLogger.assignPartitions(assignedPartitions);
        testScheduler.advanceTimeBy(6, TimeUnit.SECONDS);

        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(any(TopicPartition.class))).thenReturn(Optional.empty());
        when(partitionQueueManager.isPartitionAssigned(any(TopicPartition.class))).thenReturn(true);

        spiedWorkQueueManagerWithSpiedLogger.onCompletedProcessing(mockRecord);

        testScheduler.advanceTimeBy(500, TimeUnit.MILLISECONDS);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManagerWithSpiedLogger, "partitionsNotProcessing");
        assertEquals(1, partitionsNotProcessing.size());
        assertTrue(partitionsNotProcessing.containsAll(assignedPartitions));

        spiedWorkQueueManagerWithSpiedLogger.partitionsRevoked(assignedPartitions);

        testScheduler.advanceTimeBy(2, TimeUnit.SECONDS);

        // Verify that polling did not stop because partitionsNotProcessing became empty
        verify(spiedLogger, times(4)).debug(eq("Polling paused partitions for work. Currently there are 0 partitions not processing"));

        verifyPrivate(spiedWorkQueueManagerWithSpiedLogger).invoke("pollPartitionsNotProcessing");
        verifyPrivate(spiedWorkQueueManagerWithSpiedLogger, times(2)).invoke("isPartitionPollingPaused");
        verifyPrivate(spiedWorkQueueManagerWithSpiedLogger).invoke("pollLockedPartitions");
        verifyPrivate(spiedWorkQueueManagerWithSpiedLogger).invoke("isLockedPartitionPollingPaused");
    }

    @Test
    public void testPollPartitionsNotProcessingError() throws Exception {
        when(partitionQueueManager.peekRecord(any(TopicPartition.class)))
                .thenReturn(Optional.of(mock(KafkaConsumerRecord.class)));
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(false);
        Set<TopicPartition> topicPartitions = Set.of(
                new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)
        );
        parallelConsumerConfig.withWorkQueuePollingDelayMs(10)
                .withWaitCycleInterval(1000);
        spiedWorkQueueManager = spy(new PollingPartitionsNotProcessingError(partitionQueueManager,
                Set.of(new WorkClassification("testWorkClass", 2)), parallelConsumerConfig, vertx, metricRegistry, logger));
        spiedWorkQueueManager.assignPartitions(topicPartitions);

        UnitTestUtils.sleep(1000);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertEquals(topicPartitions.size(), partitionsNotProcessing.size());
        assertTrue(partitionsNotProcessing.containsAll(topicPartitions));

        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
        verify(vertx).setTimer(eq(50L), any(Handler.class));
    }

    @Test
    public void testPartitionsRevokedRemovesBaseWorkQueueState() {
        testPartitionsRevokedRemovesWorkQueueState(workQueueManager, vertx);
    }

    public static void testPartitionsRevokedRemovesWorkQueueState(BaseWorkQueueManager workQueueManager, Vertx vertx) {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);
        workQueueManager.partitionToWaitCycleTimerId.put(partition1, 1L);
        workQueueManager.partitionToWaitCycleTimerId.put(partition2, 2L);
        workQueueManager.partitionToWaitCycleTimerId.put(partition3, 3L);
        workQueueManager.partitionsNotProcessing.add(partition1);
        workQueueManager.partitionsNotProcessing.add(partition2);
        workQueueManager.partitionsNotProcessing.add(partition3);
        workQueueManager.lockedPartitionToAssignmentTimeMap.put(partition1, 1L);
        workQueueManager.lockedPartitionToAssignmentTimeMap.put(partition2, 2L);
        workQueueManager.lockedPartitionToAssignmentTimeMap.put(partition3, 3L);

        Set<TopicPartition> revokedPartitions = Set.of(partition1, partition3);
        workQueueManager.partitionsRevoked(revokedPartitions);

        assertEquals(1, workQueueManager.partitionToWaitCycleTimerId.size());
        Assert.assertTrue(workQueueManager.partitionToWaitCycleTimerId.containsKey(partition2));
        assertEquals(1, workQueueManager.partitionsNotProcessing.size());
        Assert.assertTrue(workQueueManager.partitionsNotProcessing.contains(partition2));
        assertEquals(1, workQueueManager.lockedPartitionToAssignmentTimeMap.size());
        Assert.assertTrue(workQueueManager.lockedPartitionToAssignmentTimeMap.containsKey(partition2));

        ArgumentCaptor<Long> timerIdCaptor = ArgumentCaptor.forClass(Long.class);
        verify(vertx, times(2)).cancelTimer(timerIdCaptor.capture());
        List<Long> canceledTimerIds = timerIdCaptor.getAllValues();
        assertEquals(2, canceledTimerIds.size());
        Assert.assertTrue(canceledTimerIds.containsAll(List.of(1L, 3L)));

        workQueueManager.clearQueues();
        verify(vertx).cancelTimer(eq(2L));
        verify(vertx).cancelTimer(eq(PERIODIC_STATE_LOGGER_TIMER_ID));
        Assert.assertTrue(workQueueManager.partitionToWaitCycleTimerId.isEmpty());
        Assert.assertTrue(workQueueManager.partitionsNotProcessing.isEmpty());
        Assert.assertTrue(workQueueManager.lockedPartitionToAssignmentTimeMap.isEmpty());
    }

    @Test
    public void testOnCompletedProcessingAddsToPartitionsNotProcessingWhenNoRecord() throws Exception {
        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        TopicPartition mockTopicPartition = new TopicPartition(TOPIC_NAME, 0);

        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.isPartitionAssigned(eq(mockTopicPartition))).thenReturn(true);

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertTrue(partitionsNotProcessing.contains(mockTopicPartition));
        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
    }

    @Test
    public void testOnCompletedProcessingQueuesPartitionWhenRecordPresent() throws Exception {
        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        KafkaConsumerRecord<String, String> mockNextRecord = mock(KafkaConsumerRecord.class);
        TopicPartition mockTopicPartition = new TopicPartition(TOPIC_NAME, 0);

        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(mockTopicPartition)).thenReturn(Optional.of(mockNextRecord));

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        verifyPrivate(spiedWorkQueueManager).invoke("queuePartitionForProcessing", mockNextRecord, mockTopicPartition);
        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertTrue(partitionsNotProcessing.isEmpty());
    }

    @Test
    public void testOnCompletedProcessingDoesNotCallPollPartitionsNotProcessingWhenNotPaused() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        TopicPartition mockTopicPartitionOne = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition mockTopicPartitionTwo = new TopicPartition(TOPIC_NAME, 1);

        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(any(TopicPartition.class))).thenReturn(Optional.empty());
        spiedWorkQueueManager.assignPartitions(Set.of(mockTopicPartitionOne, mockTopicPartitionTwo));

        testScheduler.advanceTimeBy(6, TimeUnit.SECONDS);

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertTrue(partitionsNotProcessing.contains(mockTopicPartitionOne));
        // Called once when partitions are assigned. Should not be called after record finishes processing
        verifyPrivate(spiedWorkQueueManager).invoke("pollLockedPartitions");
        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
    }

    @Test
    public void testOnCompletedProcessingWhenAllPartitionsProcessing() throws Exception {
        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        KafkaConsumerRecord<String, String> mockNextRecord = mock(KafkaConsumerRecord.class);
        TopicPartition mockTopicPartition = new TopicPartition(TOPIC_NAME, 0);

        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(mockTopicPartition)).thenReturn(Optional.of(mockNextRecord));

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        verifyPrivate(spiedWorkQueueManager).invoke("queuePartitionForProcessing", mockNextRecord, mockTopicPartition);
        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertTrue(partitionsNotProcessing.isEmpty());
        verifyPrivate(spiedWorkQueueManager, never()).invoke("pollPartitionsNotProcessing");
    }

    @Test
    public void testOnCompletedProcessingWhenPeekPartitionReturnsEmpty() throws Exception {
        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        TopicPartition mockTopicPartition = new TopicPartition(TOPIC_NAME, 0);

        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(mockTopicPartition)).thenReturn(Optional.empty());
        when(partitionQueueManager.isPartitionAssigned(mockTopicPartition)).thenReturn(true);

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertTrue(partitionsNotProcessing.contains(mockTopicPartition));
        verifyPrivate(spiedWorkQueueManager).invoke("isPartitionPollingPaused");
        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
    }

    @Test
    public void testOnCompletedProcessingInteractionWithAssignPartitions() throws Exception {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        Set<TopicPartition> assignedPartitions = Set.of(
                new TopicPartition(TOPIC_NAME, 0),
                new TopicPartition(TOPIC_NAME, 1)
        );
        spiedWorkQueueManager.assignPartitions(assignedPartitions);
        testScheduler.advanceTimeBy(6, TimeUnit.SECONDS);

        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(any(TopicPartition.class))).thenReturn(Optional.empty());
        when(partitionQueueManager.isPartitionAssigned(any(TopicPartition.class))).thenReturn(true);

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        Thread.sleep(500);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertEquals(2, partitionsNotProcessing.size());
        assertTrue(partitionsNotProcessing.containsAll(assignedPartitions));

        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
        verifyPrivate(spiedWorkQueueManager, times(2)).invoke("isPartitionPollingPaused");
        verifyPrivate(spiedWorkQueueManager).invoke("pollLockedPartitions");
        verifyPrivate(spiedWorkQueueManager).invoke("isLockedPartitionPollingPaused");
    }

    @Test
    public void testOnCompletedProcessingForUnassignedPartition() throws Exception {
        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        TopicPartition mockTopicPartition = new TopicPartition("unassigned-topic", 0);

        when(mockRecord.topic()).thenReturn("unassigned-topic");
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(mockTopicPartition)).thenReturn(Optional.empty());

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertFalse(partitionsNotProcessing.contains(mockTopicPartition));
        verifyPrivate(spiedWorkQueueManager, never()).invoke("isPartitionPollingPaused");
        verifyPrivate(spiedWorkQueueManager, never()).invoke("pollPartitionsNotProcessing");
    }

    @Test
    public void testOnCompletedProcessingRemovesPartitionsFromPartitionsCurrentlyProcessingMessage() {
        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        TopicPartition mockTopicPartition = new TopicPartition(TOPIC_NAME, 0);

        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(mockTopicPartition)).thenReturn(Optional.empty());

        spiedWorkQueueManager.partitionsCurrentlyProcessingMessage.add(mockTopicPartition);

        spiedWorkQueueManager.assignPartitions(Set.of(mockTopicPartition));

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertFalse(partitionsNotProcessing.contains(mockTopicPartition));

        assertTrue(spiedWorkQueueManager.partitionsCurrentlyProcessingMessage.isEmpty());
    }

    @Test
    public void testOnThrottledProcessingForAssignedPartition() {
        long timerId = 12345L;
        when(vertx.setTimer(anyLong(), any())).thenReturn(timerId);
        TopicPartition topicPartition0 = new TopicPartition(TOPIC_NAME, 0);
        Set<TopicPartition> assignedPartitions = Set.of(
                topicPartition0,
                new TopicPartition(TOPIC_NAME, 1)
        );
        spiedWorkQueueManager.assignPartitions(assignedPartitions);


        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        MessageHolder holder = new MessageHolder(mockRecord);
        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.reprocessRecord(holder))
                .thenReturn(Optional.of(topicPartition0));
        when(partitionQueueManager.peekRecord(eq(topicPartition0))).thenReturn(Optional.of(mockRecord));
        spiedWorkQueueManager.partitionsNotProcessing.clear();

        spiedWorkQueueManager.onThrottledProcessing(holder);

        assertFalse(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.containsKey(topicPartition0));
        assertEquals(Long.valueOf(timerId), spiedWorkQueueManager.partitionToWaitCycleTimerId.get(topicPartition0));
        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setTimer(eq((long) waitCycleInterval), timerHandlerCaptor.capture());
        assertFalse(spiedWorkQueueManager.partitionsNotProcessing.contains(topicPartition0));
        verify(spiedWorkQueueManager, never()).onCompletedProcessing(mockRecord);
        verify(spiedWorkQueueManager, never()).queuePartitionForProcessing(eq(mockRecord), eq(topicPartition0));
        // Execute timer
        timerHandlerCaptor.getValue().handle(timerId);
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());
        verify(spiedWorkQueueManager).onCompletedProcessing(mockRecord);
        assertFalse(spiedWorkQueueManager.partitionsNotProcessing.contains(topicPartition0));
        verify(spiedWorkQueueManager).queuePartitionForProcessing(eq(mockRecord), eq(topicPartition0));
    }

    @Test
    public void testOnThrottledProcessingForPreviouslyAssignedPartition() {
        long timerId = 12345L;
        when(vertx.setTimer(anyLong(), any())).thenReturn(timerId);
        TopicPartition topicPartition0 = new TopicPartition(TOPIC_NAME, 0);
        Set<TopicPartition> assignedPartitions = Set.of(
                topicPartition0,
                new TopicPartition(TOPIC_NAME, 1)
        );
        spiedWorkQueueManager.assignPartitions(assignedPartitions);

        MessageHolder mockRecord = mock(MessageHolder.class);
        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.reprocessRecord(any(MessageHolder.class)))
                .thenReturn(Optional.of(topicPartition0));
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());

        spiedWorkQueueManager.onThrottledProcessing(mockRecord);

        assertFalse(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.containsKey(topicPartition0));
        assertEquals(Long.valueOf(timerId), spiedWorkQueueManager.partitionToWaitCycleTimerId.get(topicPartition0));
        verify(vertx).setTimer(eq((long) waitCycleInterval), any());

        spiedWorkQueueManager.partitionsRevoked(Set.of(topicPartition0));
        verify(vertx).cancelTimer(timerId);
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());
        verify(spiedWorkQueueManager, never()).onCompletedProcessing(any());
    }

    @Test
    public void testOnThrottledProcessingForUnassignedPartition() {
        MessageHolder mockRecord = mock(MessageHolder.class);
        TopicPartition mockTopicPartition = new TopicPartition("unassigned-topic", 0);

        when(mockRecord.topic()).thenReturn("unassigned-topic");
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.reprocessRecord(mockRecord)).thenReturn(Optional.empty());

        spiedWorkQueueManager.onThrottledProcessing(mockRecord);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertFalse(partitionsNotProcessing.contains(mockTopicPartition));
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());
        verify(vertx, never()).setTimer(anyLong(), any());
    }

    @Test
    public void testOnProcessingErrorForAssignedPartition() {
        TopicPartition topicPartition0 = new TopicPartition(TOPIC_NAME, 0);
        Set<TopicPartition> assignedPartitions = Set.of(
                topicPartition0,
                new TopicPartition(TOPIC_NAME, 1)
        );
        spiedWorkQueueManager.assignPartitions(assignedPartitions);

        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        MessageHolder holder = new MessageHolder(mockRecord);
        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.reprocessRecord(holder))
                .thenReturn(Optional.of(topicPartition0));
        when(partitionQueueManager.peekRecord(eq(topicPartition0))).thenReturn(Optional.of(mockRecord));
        spiedWorkQueueManager.partitionsNotProcessing.clear();

        spiedWorkQueueManager.onProcessingError(holder);

        verify(spiedWorkQueueManager).onCompletedProcessing(mockRecord);
        assertFalse(spiedWorkQueueManager.partitionsNotProcessing.contains(topicPartition0));
        verify(spiedWorkQueueManager).queuePartitionForProcessing(eq(mockRecord), eq(topicPartition0));
    }

    @Test
    public void testOnProcessingErrorForUnassignedPartition() {
        MessageHolder mockRecord = mock(MessageHolder.class);
        TopicPartition mockTopicPartition = new TopicPartition("unassigned-topic", 0);

        when(mockRecord.topic()).thenReturn("unassigned-topic");
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.reprocessRecord(mockRecord)).thenReturn(Optional.empty());

        spiedWorkQueueManager.onProcessingError(mockRecord);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertFalse(partitionsNotProcessing.contains(mockTopicPartition));
        verify(spiedWorkQueueManager, never()).onCompletedProcessing(mockRecord.getConsumerRecord());
    }

    @Test
    public void testGetProcessorClassificationsWithSingleClassification() {
        SimpleWorkQueueManager workQueueManager = new SimpleWorkQueueManager(partitionQueueManager, 1, parallelConsumerConfig, metricRegistry, vertx, logger);

        Set<? extends WorkClassification> result = workQueueManager.getProcessorClassifications();

        assertEquals(1, result.size());
        result.forEach(classification -> {
            assertEquals(1, classification.getNumberOfProcessors());
            assertTrue(classification.getWhiteListedClasses().isEmpty());
            assertEquals(SIMPLE_CLASS_NAME, classification.getWorkClassification());
        });
    }

    @Test
    public void testWorkQueueStateLoggingIncludesGroupedSharedState() {
        vertx = mock(Vertx.class);
        when(vertx.setPeriodic(eq(TimeUnit.MINUTES.toMillis(1)), any())).thenReturn(PERIODIC_STATE_LOGGER_TIMER_ID);
        PollingPartitionsNotProcessingError testWorkQueueManager = new PollingPartitionsNotProcessingError(
                partitionQueueManager,
                Set.of(new WorkClassification("testWorkClass", 2)),
                parallelConsumerConfig,
                vertx,
                metricRegistry,
                logger);

        TopicPartition processingPartition1 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition processingPartition2 = new TopicPartition(TOPIC_NAME_2, 1);
        TopicPartition processingPartition3 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition waitingPartition1 = new TopicPartition(TOPIC_NAME, 3);
        TopicPartition waitingPartition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition waitingPartition3 = new TopicPartition(TOPIC_NAME_2, 0);
        TopicPartition lockedPartition1 = new TopicPartition(TOPIC_NAME, 5);
        TopicPartition lockedPartition2 = new TopicPartition(TOPIC_NAME_2, 4);
        testWorkQueueManager.partitionsCurrentlyProcessingMessage.add(processingPartition1);
        testWorkQueueManager.partitionsCurrentlyProcessingMessage.add(processingPartition2);
        testWorkQueueManager.partitionsCurrentlyProcessingMessage.add(processingPartition3);
        testWorkQueueManager.partitionsNotProcessing.add(waitingPartition1);
        testWorkQueueManager.partitionsNotProcessing.add(waitingPartition2);
        testWorkQueueManager.partitionsNotProcessing.add(waitingPartition3);
        testWorkQueueManager.lockedPartitionToAssignmentTimeMap.put(lockedPartition1, 100L);
        testWorkQueueManager.lockedPartitionToAssignmentTimeMap.put(lockedPartition2, 200L);

        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setPeriodic(eq(60000L), timerHandlerCaptor.capture());
        timerHandlerCaptor.getValue().handle(PERIODIC_STATE_LOGGER_TIMER_ID);

        ArgumentCaptor<Supplier<String>> debugCaptor = ArgumentCaptor.forClass(Supplier.class);
        verify(logger).debug(debugCaptor.capture());

        assertEquals("Kafka work queue state: "
                        + "partitionsCurrentlyProcessingMessage=[second-work-queue.topic=[1], work-queue.topic=[0, 2]], "
                        + "partitionsNotProcessing=[second-work-queue.topic=[0], work-queue.topic=[1, 3]], "
                        + "lockedPartitions=[second-work-queue.topic=[4], work-queue.topic=[5]], "
                        + "testState=[]",
                debugCaptor.getValue().get());
    }

    @Test
    public void testSqsWorkQueueStateLogging() {
        vertx = mock(Vertx.class);
        when(vertx.setPeriodic(eq(TimeUnit.MINUTES.toMillis(1)), any())).thenReturn(PERIODIC_STATE_LOGGER_TIMER_ID);
        PollingPartitionsNotProcessingError testWorkQueueManager = new PollingPartitionsNotProcessingError(
                sqsPartitionQueueManager,
                Set.of(new WorkClassification("testWorkClass", 2)),
                parallelConsumerConfig,
                vertx,
                metricRegistry,
                logger);

        TopicPartition waitingPartition = new TopicPartition(TOPIC_NAME, 1);
        testWorkQueueManager.partitionsNotProcessing.add(waitingPartition);

        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setPeriodic(eq(60000L), timerHandlerCaptor.capture());
        timerHandlerCaptor.getValue().handle(PERIODIC_STATE_LOGGER_TIMER_ID);

        ArgumentCaptor<Supplier<String>> debugCaptor = ArgumentCaptor.forClass(Supplier.class);
        verify(logger).debug(debugCaptor.capture());

        assertEquals("SQS work queue state: "
                        + "partitionsCurrentlyProcessingMessage=[], "
                        + "partitionsNotProcessing=[work-queue.topic=[1]], "
                        + "lockedPartitions=[], "
                        + "testState=[]",
                debugCaptor.getValue().get());
    }

    @Test
    public void testSnapshotWorkQueueMapGroupsPartitionsByTopicAndClassification() {
        PollingPartitionsNotProcessingError testWorkQueueManager = new PollingPartitionsNotProcessingError(
                partitionQueueManager,
                Set.of(new WorkClassification("testWorkClass", 2)),
                parallelConsumerConfig,
                vertx,
                metricRegistry,
                logger);
        WorkClassification smallClassification = new WorkClassification("small", 1);
        WorkClassification mediumClassification = new WorkClassification("medium", 1);
        Map<WorkClassification, List<TopicPartition>> workQueueMap = Map.of(
                smallClassification, List.of(
                        new TopicPartition(TOPIC_NAME, 2),
                        new TopicPartition(TOPIC_NAME_2, 1),
                        new TopicPartition(TOPIC_NAME, 0)),
                mediumClassification, List.of(
                        new TopicPartition(TOPIC_NAME_2, 4),
                        new TopicPartition(TOPIC_NAME_2, 3)));

        assertEquals(
                "{medium=[second-work-queue.topic=[3, 4]], small=[second-work-queue.topic=[1], work-queue.topic=[0, 2]]}",
                testWorkQueueManager.snapshotWorkQueueMap(workQueueMap));
    }

    static class PollingPartitionsNotProcessingError extends BaseWorkQueueManager {

        protected PollingPartitionsNotProcessingError(PartitionQueueManager partitionQueueManager,
                                                      Set<WorkClassification> workClassifications,
                                                      ParallelConsumer parallelConsumerConfig,
                                                      Vertx vertx,
                                                      DefaultMetricRegistry metricRegistry,
                                                      ContextLogger logger) {
            super(partitionQueueManager, workClassifications, parallelConsumerConfig, vertx, metricRegistry, logger);
        }

        @Override
        protected void initWorkerQueueSizeMetric(DefaultMetricRegistry metricRegistry,
                                                 Set<WorkClassification> workClassifications) {
            // do nothing
        }

        @Override
        public Optional<MessageHolder> takeRecord(WorkClassification workClassification) {
            return Optional.empty();
        }

        @Override
        protected String getImplementationSpecificStateSnapshot() {
            return ", testState=[]";
        }

        @Override
        public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {

        }

        @Override
        protected void queuePartitionForProcessing(KafkaConsumerRecord<String, String> record, TopicPartition topicPartition) {
            throw new RuntimeException("Error in queuePartitionForProcessing");
        }

        @Override
        public void clearQueues() {

        }
    }
}