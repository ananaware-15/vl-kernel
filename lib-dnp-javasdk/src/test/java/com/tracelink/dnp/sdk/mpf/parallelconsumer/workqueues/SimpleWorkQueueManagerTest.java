/*
 * Copyright (C) 2026. TraceLink Inc.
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
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.DistributionSummary;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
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

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManagerTest.PERIODIC_STATE_LOGGER_TIMER_ID;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManagerTest.TOPIC_NAME_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getKafkaConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_SQS_WORKER_QUEUE_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORKER_QUEUE_SIZE;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFConfigRetriever.class})
public class SimpleWorkQueueManagerTest {

    public static final String TOPIC_NAME = "work-queue.topic";
    private SimpleWorkQueueManager workQueueManager;
    private PartitionQueueManager partitionQueueManager;
    private ParallelConsumer parallelConsumerConfig;
    private Vertx vertx;
    private DefaultMetricRegistry metricRegistry;
    private DistributionSummary summary;
    private DistributionSummary sqsSummary;
    private ContextLogger logger;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", SimpleWorkQueueManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", SimpleWorkQueueManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        vertx = mock(Vertx.class);
        when(vertx.setPeriodic(eq(TimeUnit.MINUTES.toMillis(1)), any())).thenReturn(PERIODIC_STATE_LOGGER_TIMER_ID);
        metricRegistry = mock(DefaultMetricRegistry.class);
        partitionQueueManager = mock(PartitionQueueManager.class);
        summary = mock(DistributionSummary.class);
        sqsSummary = mock(DistributionSummary.class);
        parallelConsumerConfig = new ParallelConsumer()
                .withWaitCycleInterval(5000)
                .withWorkQueuePollingDelayMs(500)
                .withRedisPartitionLockPollingIntervalMs(5000)
                .withRedisPartitionLockTimeoutMs(30000)
                .withMaxMessageProcessingTimeInMins(2);
        when(metricRegistry.summary(eq(SimpleWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList()))
                .thenReturn(summary);
        when(metricRegistry.summary(eq(SimpleWorkQueueManager.class), eq(PC_SQS_WORKER_QUEUE_SIZE), anyList()))
                .thenReturn(sqsSummary);
        logger = spy(UnitTestUtils.createUnitTestLogger(SimpleWorkQueueManagerTest.class));

        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(false);
        mockStatic(MPFConfigRetriever.class);
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);

        workQueueManager = new SimpleWorkQueueManager(partitionQueueManager, 10, parallelConsumerConfig,
                metricRegistry, vertx, logger);
    }

    @Test
    public void testTakeRecordReturnsEmptyOptionalWhenWorkQueueIsEmpty() {
        Optional<MessageHolder> result = workQueueManager.takeRecord(workQueueManager.getSimpleWorkClassification());
        assertTrue(result.isEmpty());
    }

    @Test
    public void testTakeRecordReturnsEmptyOptionalWhenPartitionQueueManagerReturnsEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, 0);
        KafkaConsumerRecord<String, String> expectedRecord = getKafkaConsumerRecord(TOPIC_NAME, 0);
        workQueueManager.assignPartitions(Set.of(topicPartition));
        workQueueManager.queuePartitionForProcessing(expectedRecord, topicPartition);

        when(partitionQueueManager.takeRecord(topicPartition)).thenReturn(Optional.empty());

        Optional<MessageHolder> result = workQueueManager
                .takeRecord(workQueueManager.getSimpleWorkClassification());

        assertTrue(result.isEmpty());
        verify(partitionQueueManager, atLeastOnce()).takeRecord(topicPartition);

        Set<TopicPartition> partitionsCurrentlyProcessingMessage = Whitebox.getInternalState(workQueueManager, "partitionsCurrentlyProcessingMessage");
        assertTrue(partitionsCurrentlyProcessingMessage.isEmpty());

        verify(logger).info("Attempted to take a record for partition {}"
                + " from the partition queue, but no record was found.", topicPartition);
    }

    @Test
    public void testTakeRecordReturnNonEmptyOptional() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, 0);
        KafkaConsumerRecord<String, String> expectedRecord = getKafkaConsumerRecord(TOPIC_NAME, 0);
        workQueueManager.assignPartitions(Set.of(topicPartition));

        when(partitionQueueManager.takeRecord(topicPartition)).thenReturn(Optional.of(new MessageHolder(expectedRecord)));
        when(partitionQueueManager.peekRecord(topicPartition)).thenReturn(Optional.of(expectedRecord));

        TestUtils.sleep(1000);

        Optional<MessageHolder> result = workQueueManager.takeRecord(workQueueManager.getSimpleWorkClassification());

        assertTrue(result.isPresent());
        assertEquals(expectedRecord, result.get().getConsumerRecord());
        verify(partitionQueueManager, atLeastOnce()).takeRecord(topicPartition);
        verify(partitionQueueManager, atLeastOnce()).peekRecord(topicPartition);

        Set<TopicPartition> partitionsCurrentlyProcessingMessage = Whitebox.getInternalState(workQueueManager, "partitionsCurrentlyProcessingMessage");
        assertFalse(partitionsCurrentlyProcessingMessage.isEmpty());
        assertTrue(partitionsCurrentlyProcessingMessage.contains(topicPartition));
    }

    @Test
    public void testPartitionsRevokedRemovesPartitionsFromWorkQueue() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition partition4 = new TopicPartition(TOPIC_NAME, 3);
        workQueueManager.partitionToWaitCycleTimerId.put(partition1, 1L);
        workQueueManager.partitionToWaitCycleTimerId.put(partition2, 2L);
        workQueueManager.partitionToWaitCycleTimerId.put(partition3, 3L);
        workQueueManager.partitionToWaitCycleTimerId.put(partition4, 4L);

        workQueueManager.assignPartitions(Set.of(partition1, partition2, partition3));
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 0), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 1), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 2), partition3);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 3), partition4);

        Set<TopicPartition> revokedPartitions = Set.of(partition1, partition3, partition4);
        workQueueManager.partitionsRevoked(revokedPartitions);

        ConcurrentLinkedQueue<TopicPartition> workQueue =
                Whitebox.getInternalState(workQueueManager, "workQueue", SimpleWorkQueueManager.class);
        assertEquals(1, workQueue.size());
        assertTrue(workQueue.contains(partition2));
        assertFalse(workQueue.contains(partition1));
        assertFalse(workQueue.contains(partition3));
        assertFalse(workQueue.contains(partition4));

        assertEquals(1, workQueueManager.partitionToWaitCycleTimerId.size());
        assertTrue(workQueueManager.partitionToWaitCycleTimerId.containsKey(partition2));
        ArgumentCaptor<Long> timerIdCaptor = ArgumentCaptor.forClass(Long.class);
        verify(vertx, times(3)).cancelTimer(timerIdCaptor.capture());
        List<Long> canceledTimerIds = timerIdCaptor.getAllValues();
        assertEquals(3, canceledTimerIds.size());
        assertTrue(canceledTimerIds.containsAll(List.of(1L, 3L, 4L)));

        workQueueManager.clearQueues();
        assertTrue(workQueue.isEmpty());
        verify(vertx).cancelTimer(eq(2L));
        assertTrue(workQueueManager.partitionToWaitCycleTimerId.isEmpty());
    }

    @Test
    public void testPartitionsNotAddedToWorkQueueIfStillProcessingMessage() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);

        workQueueManager.partitionsCurrentlyProcessingMessage.add(partition1);
        workQueueManager.partitionsCurrentlyProcessingMessage.add(partition2);

        ConcurrentLinkedQueue<TopicPartition> workQueue = Whitebox.getInternalState(workQueueManager, "workQueue");
        assertTrue(workQueue.isEmpty());

        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 0), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 1), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 2), partition3);

        workQueue = Whitebox.getInternalState(workQueueManager, "workQueue");
        assertEquals(1, workQueue.size());
        assertFalse(workQueue.contains(partition1));
        assertFalse(workQueue.contains(partition2));
        assertTrue(workQueue.contains(partition3));
    }

    @Test
    public void testPartitionsNotAddedAgainToWorkQueueIfAlreadyPresent() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);

        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 0), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 1), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 2), partition3);

        ConcurrentLinkedQueue<TopicPartition> workQueue = Whitebox.getInternalState(workQueueManager, "workQueue");
        assertEquals(3, workQueue.size());
        assertTrue(workQueue.contains(partition1));
        assertTrue(workQueue.contains(partition2));
        assertTrue(workQueue.contains(partition3));

        // try to queue them again
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 0), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 1), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 2), partition3);

        workQueue = Whitebox.getInternalState(workQueueManager, "workQueue");
        assertEquals(3, workQueue.size());
        assertTrue(workQueue.contains(partition1));
        assertTrue(workQueue.contains(partition2));
        assertTrue(workQueue.contains(partition3));
    }

    @Test
    public void testPartitionsRevokedRemovesWorkQueueState() {
        BaseWorkQueueManagerTest.testPartitionsRevokedRemovesWorkQueueState(workQueueManager, vertx);
    }

    @Test
    public void testPauseResumeQueue() {
        TopicPartition t1p0 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition t1p1 = new TopicPartition(TOPIC_NAME, 1);

        when(partitionQueueManager.takeRecord(t1p0)).thenReturn(Optional.of(new MessageHolder(getKafkaConsumerRecord(TOPIC_NAME, 0))));
        when(partitionQueueManager.takeRecord(t1p1)).thenReturn(Optional.of(new MessageHolder(getKafkaConsumerRecord(TOPIC_NAME, 1))));
        when(partitionQueueManager.peekRecord(t1p0)).thenReturn(Optional.of(getKafkaConsumerRecord(TOPIC_NAME, 0)));
        when(partitionQueueManager.peekRecord(t1p1)).thenReturn(Optional.of(getKafkaConsumerRecord(TOPIC_NAME, 1)));

        workQueueManager.assignPartitions(Set.of(t1p0, t1p1));

        UnitTestUtils.sleep(2000);

        assertTrue(workQueueManager.takeRecord(workQueueManager.getSimpleWorkClassification()).isPresent());

        workQueueManager.pauseWorkQueues();

        assertTrue(workQueueManager.takeRecord(workQueueManager.getSimpleWorkClassification()).isEmpty());

        workQueueManager.resumeWorkQueues();

        assertTrue(workQueueManager.takeRecord(workQueueManager.getSimpleWorkClassification()).isPresent());
    }

    @Test
    public void testMetricSummaryRecording() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition partition4 = new TopicPartition(TOPIC_NAME, 3);

        workQueueManager.assignPartitions(Set.of(partition1, partition2, partition3));
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 0), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 1), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 2), partition3);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 3), partition4);

        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setPeriodic(eq(5000L), timerHandlerCaptor.capture());
        verify(metricRegistry, never()).summary(eq(SimpleWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList());
        timerHandlerCaptor.getValue().handle(1234L);
        verify(metricRegistry, times(1)).summary(eq(SimpleWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList());
        verify(summary).record(4.0);
    }

    @Test
    public void testStateSnapshotLogging() {
        TopicPartition processingPartition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition processingPartition2 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition processingPartition3 = new TopicPartition(TOPIC_NAME_2, 1);
        TopicPartition waitingPartition1 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition waitingPartition2 = new TopicPartition(TOPIC_NAME_2, 0);
        TopicPartition lockedPartition1 = new TopicPartition(TOPIC_NAME, 3);
        TopicPartition lockedPartition2 = new TopicPartition(TOPIC_NAME_2, 4);
        TopicPartition queuedPartition1 = new TopicPartition(TOPIC_NAME, 4);
        TopicPartition queuedPartition2 = new TopicPartition(TOPIC_NAME, 6);
        TopicPartition queuedPartition3 = new TopicPartition(TOPIC_NAME_2, 2);
        workQueueManager.partitionsCurrentlyProcessingMessage.add(processingPartition1);
        workQueueManager.partitionsCurrentlyProcessingMessage.add(processingPartition2);
        workQueueManager.partitionsCurrentlyProcessingMessage.add(processingPartition3);
        workQueueManager.partitionsNotProcessing.add(waitingPartition1);
        workQueueManager.partitionsNotProcessing.add(waitingPartition2);
        workQueueManager.lockedPartitionToAssignmentTimeMap.put(lockedPartition1, 100L);
        workQueueManager.lockedPartitionToAssignmentTimeMap.put(lockedPartition2, 200L);
        ConcurrentLinkedQueue<TopicPartition> workQueue = Whitebox.getInternalState(workQueueManager, "workQueue");
        workQueue.add(queuedPartition1);
        workQueue.add(queuedPartition2);
        workQueue.add(queuedPartition3);

        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setPeriodic(eq(60000L), timerHandlerCaptor.capture());
        timerHandlerCaptor.getValue().handle(1234L);

        ArgumentCaptor<Supplier<String>> debugCaptor = ArgumentCaptor.forClass(Supplier.class);
        verify(logger).debug(debugCaptor.capture());
        String logMessage = debugCaptor.getValue().get();
        assertTrue(logMessage.contains("partitionsCurrentlyProcessingMessage=["
                + TOPIC_NAME_2 + "=[1], " + TOPIC_NAME + "=[0, 2]]"));
        assertTrue(logMessage.contains("partitionsNotProcessing=["
                + TOPIC_NAME_2 + "=[0], " + TOPIC_NAME + "=[1]]"));
        assertTrue(logMessage.contains("lockedPartitions=["
                + TOPIC_NAME_2 + "=[4], " + TOPIC_NAME + "=[3]]"));
        assertTrue(logMessage.contains("workQueue=["
                + TOPIC_NAME_2 + "=[2], " + TOPIC_NAME + "=[4, 6]]"));
    }

    @Test
    public void testSqsMetricSummaryRecording() {
        partitionQueueManager = mock(SqsPartitionQueueManager.class);
        vertx = mock(Vertx.class);
        workQueueManager = new SimpleWorkQueueManager(partitionQueueManager, 10, parallelConsumerConfig,
                metricRegistry, vertx, UnitTestUtils.createUnitTestLogger(SimpleWorkQueueManagerTest.class));
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition partition4 = new TopicPartition(TOPIC_NAME, 3);

        workQueueManager.assignPartitions(Set.of(partition1, partition2, partition3));
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 0), partition1);
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 1), partition2);
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 2), partition3);
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 3), partition4);

        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setPeriodic(eq(5000L), timerHandlerCaptor.capture());
        verify(metricRegistry, never()).summary(eq(SimpleWorkQueueManager.class), eq(PC_SQS_WORKER_QUEUE_SIZE), anyList());
        timerHandlerCaptor.getValue().handle(1234L);
        verify(metricRegistry, times(1)).summary(eq(SimpleWorkQueueManager.class), eq(PC_SQS_WORKER_QUEUE_SIZE), anyList());
        verify(sqsSummary).record(4.0);
        verify(metricRegistry, never()).summary(eq(SimpleWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList());
    }
}
