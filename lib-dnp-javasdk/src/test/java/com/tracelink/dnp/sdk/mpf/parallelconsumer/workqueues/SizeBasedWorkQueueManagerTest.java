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
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.SizeBasedWorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.DistributionSummary;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import junit.framework.TestCase;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManagerTest.PERIODIC_STATE_LOGGER_TIMER_ID;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManagerTest.TOPIC_NAME_2;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SizeBasedWorkQueueManager.BYTES_IN_KB;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getKafkaConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getKafkaConsumerRecordWithMessageSize;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_SQS_WORKER_QUEUE_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORKER_QUEUE_SIZE;
import static junit.framework.TestCase.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({MPFConfigRetriever.class})
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class SizeBasedWorkQueueManagerTest {

    private Vertx vertx;
    private PartitionQueueManager partitionQueueManager;
    private SizeBasedWorkQueueManager workQueueManager;
    private ParallelConsumer parallelConsumerConfig;
    private DefaultMetricRegistry metricRegistry;
    private DistributionSummary summary;
    private DistributionSummary sqsSummary;
    private ContextLogger logger;

    private static final String TOPIC_NAME = "work-queue.topic";
    private static final String SMALL_WORK_CLASS = "SMALL";
    private static final String MEDIUM_WORK_CLASS = "MEDIUM";
    private static final String LARGE_WORK_CLASS = "LARGE";
    private final SizeBasedWorkClassification small = new SizeBasedWorkClassification(SMALL_WORK_CLASS, 5,
            List.of(), 0, true);
    private final SizeBasedWorkClassification medium = new SizeBasedWorkClassification(MEDIUM_WORK_CLASS, 3,
            List.of(SMALL_WORK_CLASS), 100, false);
    private final SizeBasedWorkClassification large = new SizeBasedWorkClassification(LARGE_WORK_CLASS, 2,
            List.of(MEDIUM_WORK_CLASS, SMALL_WORK_CLASS), 1000, false);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", SizeBasedWorkQueueManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", SizeBasedWorkQueueManagerTest.class);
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
                .withWorkQueuePollingDelayMs(500)
                .withWaitCycleInterval(500)
                .withRedisPartitionLockTimeoutMs(30000)
                .withRedisPartitionLockPollingIntervalMs(5000)
                .withMaxMessageProcessingTimeInMins(2);
        logger = spy(UnitTestUtils.createUnitTestLogger(SizeBasedWorkQueueManager.class));

        when(metricRegistry.summary(eq(SizeBasedWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList()))
                .thenReturn(summary);
        when(metricRegistry.summary(eq(SizeBasedWorkQueueManager.class), eq(PC_SQS_WORKER_QUEUE_SIZE), anyList()))
                .thenReturn(sqsSummary);

        MPFConfigRetriever mpfConfigRetriever = PowerMockito.mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(false);
        mockStatic(MPFConfigRetriever.class);
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);

        workQueueManager = spy(new SizeBasedWorkQueueManager(partitionQueueManager,
                Map.of(SMALL_WORK_CLASS, small, MEDIUM_WORK_CLASS, medium, LARGE_WORK_CLASS, large),
                parallelConsumerConfig, metricRegistry, vertx, logger));
    }

    @Test
    public void testTakeRecordReturnsEmptyOptionalWhenWorkQueueIsEmpty() {
        Optional<MessageHolder> result = workQueueManager.takeRecord(small);
        assertTrue(result.isEmpty());
    }

    @Test
    public void testTakeRecordReturnsWhenUsingDifferentWorkClassificationObject() {
        Optional<MessageHolder> result =
                workQueueManager.takeRecord(new SizeBasedWorkClassification(SMALL_WORK_CLASS, 5,
                        List.of(), 0, true));
        assertTrue(result.isEmpty());
    }

    @Test
    public void testTakeRecordReturnsEmptyOptionalWhenPartitionQueueManagerReturnsEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, 0);
        KafkaConsumerRecord<String, String> expectedRecord = getKafkaConsumerRecord(TOPIC_NAME, 0);
        workQueueManager.assignPartitions(Set.of(topicPartition));
        workQueueManager.queuePartitionForProcessing(expectedRecord, topicPartition);

        Set<TopicPartition> partitionsAwareOf = Whitebox.getInternalState(workQueueManager, "partitionsAwareOf");
        assertEquals(1, partitionsAwareOf.size());
        assertTrue(partitionsAwareOf.contains(topicPartition));

        when(partitionQueueManager.takeRecord(topicPartition)).thenReturn(Optional.empty());

        Optional<MessageHolder> result = workQueueManager.takeRecord(small);

        TestCase.assertTrue(result.isEmpty());
        verify(partitionQueueManager, atLeastOnce()).takeRecord(topicPartition);

        Set<TopicPartition> partitionsCurrentlyProcessingMessage = Whitebox.getInternalState(workQueueManager, "partitionsCurrentlyProcessingMessage");
        assertTrue(partitionsCurrentlyProcessingMessage.isEmpty());

        partitionsAwareOf = Whitebox.getInternalState(workQueueManager, "partitionsAwareOf");
        assertTrue(partitionsAwareOf.isEmpty());
        verify(logger).info("Attempted to take a record for partition {} from the partition queue for work "
                + "classification {}, but no record was found.", topicPartition, small);
    }

    @Test
    public void testTakeRecordReturnNonEmptyOptional() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, 0);
        KafkaConsumerRecord<String, String> expectedRecord = getKafkaConsumerRecord(TOPIC_NAME, 0);
        workQueueManager.assignPartitions(Set.of(topicPartition));

        when(partitionQueueManager.takeRecord(topicPartition)).thenReturn(Optional.of(new MessageHolder(expectedRecord)));
        when(partitionQueueManager.peekRecord(topicPartition)).thenReturn(Optional.of(expectedRecord));

        TestUtils.sleep(1000);

        Optional<MessageHolder> result = workQueueManager.takeRecord(small);

        TestCase.assertTrue(result.isPresent());
        assertEquals(expectedRecord, result.get().getConsumerRecord());
        verify(partitionQueueManager, atLeastOnce()).takeRecord(topicPartition);
        verify(partitionQueueManager, atLeastOnce()).peekRecord(topicPartition);

        Set<TopicPartition> partitionsCurrentlyProcessingMessage = Whitebox.getInternalState(workQueueManager, "partitionsCurrentlyProcessingMessage");
        assertFalse(partitionsCurrentlyProcessingMessage.isEmpty());
        assertTrue(partitionsCurrentlyProcessingMessage.contains(topicPartition));
    }

    @Test
    public void testTakeRecordFromWhiteListedClass() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, 0);
        KafkaConsumerRecord<String, String> expectedRecord = getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 0, 100L);
        workQueueManager.assignPartitions(Set.of(topicPartition));

        when(partitionQueueManager.takeRecord(topicPartition)).thenReturn(Optional.of(new MessageHolder(expectedRecord)));
        when(partitionQueueManager.peekRecord(topicPartition)).thenReturn(Optional.of(expectedRecord));

        TestUtils.sleep(1000);

        Optional<MessageHolder> result = workQueueManager.takeRecord(large);

        TestCase.assertTrue(result.isPresent());
        assertEquals(expectedRecord, result.get().getConsumerRecord());
        verify(partitionQueueManager, atLeastOnce()).takeRecord(topicPartition);
        verify(partitionQueueManager, atLeastOnce()).peekRecord(topicPartition);
        verify(workQueueManager, times(3)).takeRecordForClass(any());

        Set<TopicPartition> partitionsCurrentlyProcessingMessage = Whitebox.getInternalState(workQueueManager, "partitionsCurrentlyProcessingMessage");
        assertEquals(1, partitionsCurrentlyProcessingMessage.size());
        assertTrue(partitionsCurrentlyProcessingMessage.contains(topicPartition));
    }

    @Test
    public void testQueuePartitionForProcessing() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition partition4 = new TopicPartition(TOPIC_NAME, 3);
        TopicPartition partition5 = new TopicPartition(TOPIC_NAME, 4);
        TopicPartition partition6 = new TopicPartition(TOPIC_NAME, 5);
        TopicPartition partition7 = new TopicPartition(TOPIC_NAME, 6);

        workQueueManager.assignPartitions(Set.of(partition1, partition2, partition3, partition4, partition5, partition6));
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 0, 59L * BYTES_IN_KB), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 1, 99999L), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 2, 100L * BYTES_IN_KB), partition3);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 3, 999999L), partition4);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 4, 1000L * BYTES_IN_KB), partition5);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 5, 3000L * BYTES_IN_KB), partition6);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecord(TOPIC_NAME, 6), partition7);

        Map<WorkClassification, ConcurrentLinkedQueue<TopicPartition>> workQueueMap =
                Whitebox.getInternalState(workQueueManager, "workQueueMap", SizeBasedWorkQueueManager.class);
        assertEquals(3, workQueueMap.size());
        assertEquals(3, workQueueMap.get(small).size());
        assertEquals(2, workQueueMap.get(medium).size());
        assertEquals(2, workQueueMap.get(large).size());
    }

    @Test
    public void testPartitionsRevokedRemovesPartitionsFromWorkQueue() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition partition4 = new TopicPartition(TOPIC_NAME, 3);
        TopicPartition partition5 = new TopicPartition(TOPIC_NAME, 4);
        workQueueManager.partitionToWaitCycleTimerId.put(partition1, 1L);
        workQueueManager.partitionToWaitCycleTimerId.put(partition2, 2L);
        workQueueManager.partitionToWaitCycleTimerId.put(partition3, 3L);
        workQueueManager.partitionToWaitCycleTimerId.put(partition4, 4L);
        workQueueManager.partitionToWaitCycleTimerId.put(partition5, 5L);

        workQueueManager.assignPartitions(Set.of(partition1, partition2, partition3, partition4, partition5));
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 0, 99L * BYTES_IN_KB), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 1, 200L * BYTES_IN_KB), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 2, 1001L * BYTES_IN_KB), partition3);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 3, 100L * BYTES_IN_KB), partition4);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 4, 3000L * BYTES_IN_KB), partition5);

        Set<TopicPartition> revokedPartitions = Set.of(partition1, partition3, partition4);
        workQueueManager.partitionsRevoked(revokedPartitions);

        Map<WorkClassification, ConcurrentLinkedQueue<TopicPartition>> workQueueMap =
                Whitebox.getInternalState(workQueueManager, "workQueueMap", SizeBasedWorkQueueManager.class);
        assertEquals(3, workQueueMap.size());
        assertEquals(0, workQueueMap.get(small).size());
        assertEquals(1, workQueueMap.get(medium).size());
        assertEquals(1, workQueueMap.get(large).size());
        assertTrue(workQueueMap.get(medium).contains(partition2));
        assertTrue(workQueueMap.get(large).contains(partition5));
        assertFalse(workQueueMap.get(small).contains(partition1));
        assertFalse(workQueueMap.get(large).contains(partition3));
        assertFalse(workQueueMap.get(medium).contains(partition4));

        assertEquals(2, workQueueManager.partitionToWaitCycleTimerId.size());
        assertTrue(workQueueManager.partitionToWaitCycleTimerId.containsKey(partition2));
        assertTrue(workQueueManager.partitionToWaitCycleTimerId.containsKey(partition5));
        ArgumentCaptor<Long> timerIdCaptor = ArgumentCaptor.forClass(Long.class);
        verify(vertx, times(3)).cancelTimer(timerIdCaptor.capture());
        List<Long> canceledTimerIds = timerIdCaptor.getAllValues();
        assertEquals(3, canceledTimerIds.size());
        assertTrue(canceledTimerIds.containsAll(List.of(1L, 3L, 4L)));

        workQueueManager.clearQueues();
        assertTrue(workQueueMap.get(small).isEmpty());
        assertTrue(workQueueMap.get(medium).isEmpty());
        assertTrue(workQueueMap.get(large).isEmpty());
        verify(vertx).cancelTimer(eq(2L));
        assertTrue(workQueueManager.partitionToWaitCycleTimerId.isEmpty());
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

        TestCase.assertTrue(workQueueManager.takeRecord(small).isPresent());

        workQueueManager.pauseWorkQueues();

        TestCase.assertTrue(workQueueManager.takeRecord(small).isEmpty());
        TestCase.assertTrue(workQueueManager.takeRecord(medium).isEmpty());
        TestCase.assertTrue(workQueueManager.takeRecord(large).isEmpty());

        workQueueManager.resumeWorkQueues();

        TestCase.assertTrue(workQueueManager.takeRecord(small).isPresent());
    }

    @Test
    public void testPartitionsNotAddedToWorkQueueIfStillProcessingMessage() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 3);
        TopicPartition partition4 = new TopicPartition(TOPIC_NAME, 4);
        TopicPartition partition5 = new TopicPartition(TOPIC_NAME, 5);
        TopicPartition partition6 = new TopicPartition(TOPIC_NAME, 6);

        workQueueManager.partitionsCurrentlyProcessingMessage.add(partition1);
        workQueueManager.partitionsCurrentlyProcessingMessage.add(partition2);
        workQueueManager.partitionsCurrentlyProcessingMessage.add(partition5);

        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 1, 59L * BYTES_IN_KB), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 2, 99999L), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 3, 100L * BYTES_IN_KB), partition3);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 4, 999999L), partition4);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 5, 1000L * BYTES_IN_KB), partition5);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 6, 3000L * BYTES_IN_KB), partition6);

        Map<WorkClassification, ConcurrentLinkedQueue<TopicPartition>> workQueueMap = Whitebox.getInternalState(workQueueManager, "workQueueMap");

        assertNotNull(workQueueMap.get(small));
        assertFalse(workQueueMap.get(small).contains(partition1));
        assertFalse(workQueueMap.get(small).contains(partition2));

        assertNotNull(workQueueMap.get(medium));
        assertTrue(workQueueMap.get(medium).contains(partition3));
        assertTrue(workQueueMap.get(medium).contains(partition4));

        assertNotNull(workQueueMap.get(large));
        assertFalse(workQueueMap.get(large).contains(partition5));
        assertTrue(workQueueMap.get(large).contains(partition6));
    }

    @Test
    public void testPartitionsNotAddedAgainToWorkQueueIfAlreadyPresent() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 3);

        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 1, 59L * BYTES_IN_KB), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 2, 99999L), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 3, 100L * BYTES_IN_KB), partition3);

        Map<WorkClassification, ConcurrentLinkedQueue<TopicPartition>> workQueueMap = Whitebox.getInternalState(workQueueManager, "workQueueMap");
        assertNotNull(workQueueMap.get(small));
        assertEquals(2, workQueueMap.get(small).size());
        assertTrue(workQueueMap.get(small).contains(partition1));
        assertTrue(workQueueMap.get(small).contains(partition2));

        assertNotNull(workQueueMap.get(medium));
        assertEquals(1, workQueueMap.get(medium).size());
        assertTrue(workQueueMap.get(medium).contains(partition3));

        // try to queue them again
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 1, 59L * BYTES_IN_KB), partition1);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 2, 99999L), partition2);
        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 3, 100L * BYTES_IN_KB), partition3);

        workQueueMap = Whitebox.getInternalState(workQueueManager, "workQueueMap");
        assertNotNull(workQueueMap.get(small));
        assertEquals(2, workQueueMap.get(small).size());
        assertTrue(workQueueMap.get(small).contains(partition1));
        assertTrue(workQueueMap.get(small).contains(partition2));

        assertNotNull(workQueueMap.get(medium));
        assertEquals(1, workQueueMap.get(medium).size());
        assertTrue(workQueueMap.get(medium).contains(partition3));
    }

    @Test
    public void testPartitionsNotAddedAgainToWorkQueueIfPresentInWorkQueueOfDifferentClass() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 1);

        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 1, 59L * BYTES_IN_KB), partition1);

        Map<WorkClassification, ConcurrentLinkedQueue<TopicPartition>> workQueueMap = Whitebox.getInternalState(workQueueManager, "workQueueMap");
        assertNotNull(workQueueMap.get(small));
        assertEquals(1, workQueueMap.get(small).size());
        assertTrue(workQueueMap.get(small).contains(partition1));

        Set<TopicPartition> partitionsAwareOf = Whitebox.getInternalState(workQueueManager, "partitionsAwareOf");
        assertEquals(1, partitionsAwareOf.size());
        assertTrue(partitionsAwareOf.contains(partition1));

        workQueueManager.queuePartitionForProcessing(getKafkaConsumerRecordWithMessageSize(TOPIC_NAME, 1, 100L * BYTES_IN_KB), partition1);

        assertNotNull(workQueueMap.get(small));
        assertEquals(1, workQueueMap.get(small).size());
        assertTrue(workQueueMap.get(small).contains(partition1));

        assertNotNull(workQueueMap.get(medium));
        assertEquals(0, workQueueMap.get(medium).size());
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
        verify(metricRegistry, times(3)).summary(eq(SizeBasedWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList());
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
        TopicPartition smallQueuedPartition1 = new TopicPartition(TOPIC_NAME, 4);
        TopicPartition smallQueuedPartition2 = new TopicPartition(TOPIC_NAME_2, 2);
        TopicPartition mediumQueuedPartition1 = new TopicPartition(TOPIC_NAME, 5);
        TopicPartition mediumQueuedPartition2 = new TopicPartition(TOPIC_NAME_2, 3);

        workQueueManager.partitionsCurrentlyProcessingMessage.add(processingPartition1);
        workQueueManager.partitionsCurrentlyProcessingMessage.add(processingPartition2);
        workQueueManager.partitionsCurrentlyProcessingMessage.add(processingPartition3);
        workQueueManager.partitionsNotProcessing.add(waitingPartition1);
        workQueueManager.partitionsNotProcessing.add(waitingPartition2);
        workQueueManager.lockedPartitionToAssignmentTimeMap.put(lockedPartition1, 100L);
        workQueueManager.lockedPartitionToAssignmentTimeMap.put(lockedPartition2, 200L);
        Set<TopicPartition> partitionsAwareOf = Whitebox.getInternalState(workQueueManager, "partitionsAwareOf");
        partitionsAwareOf.add(smallQueuedPartition1);
        partitionsAwareOf.add(smallQueuedPartition2);
        partitionsAwareOf.add(mediumQueuedPartition1);
        partitionsAwareOf.add(mediumQueuedPartition2);
        Map<WorkClassification, ConcurrentLinkedQueue<TopicPartition>> workQueueMap =
                Whitebox.getInternalState(workQueueManager, "workQueueMap");
        workQueueMap.get(small).add(smallQueuedPartition1);
        workQueueMap.get(small).add(smallQueuedPartition2);
        workQueueMap.get(medium).add(mediumQueuedPartition1);
        workQueueMap.get(medium).add(mediumQueuedPartition2);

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
        assertTrue(logMessage.contains("partitionsAwareOf=["
                + TOPIC_NAME_2 + "=[2, 3], " + TOPIC_NAME + "=[4, 5]]"));
        assertTrue(logMessage.contains("workQueueMap={"));
        assertTrue(logMessage.contains("SMALL=[" + TOPIC_NAME_2 + "=[2], " + TOPIC_NAME + "=[4]]"));
        assertTrue(logMessage.contains("MEDIUM=[" + TOPIC_NAME_2 + "=[3], " + TOPIC_NAME + "=[5]]"));
        assertTrue(logMessage.contains("LARGE=[]"));
    }

    @Test
    public void testSqsMetricSummaryRecording() {
        partitionQueueManager = PowerMockito.mock(SqsPartitionQueueManager.class);
        vertx = PowerMockito.mock(Vertx.class);
        workQueueManager = spy(new SizeBasedWorkQueueManager(partitionQueueManager,
                Map.of(SMALL_WORK_CLASS, small, MEDIUM_WORK_CLASS, medium, LARGE_WORK_CLASS, large),
                parallelConsumerConfig, metricRegistry, vertx,
                UnitTestUtils.createUnitTestLogger(SizeBasedWorkQueueManager.class)));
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
        verify(metricRegistry, times(3)).summary(eq(SizeBasedWorkQueueManager.class), eq(PC_SQS_WORKER_QUEUE_SIZE), anyList());
        verify(sqsSummary).record(4.0);
        verify(metricRegistry, never()).summary(eq(SimpleWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList());
    }
}
