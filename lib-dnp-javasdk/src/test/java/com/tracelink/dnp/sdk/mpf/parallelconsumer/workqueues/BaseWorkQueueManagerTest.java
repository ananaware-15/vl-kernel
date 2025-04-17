/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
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
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Optional;
import java.util.Set;

import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SimpleWorkQueueManager.SIMPLE_CLASS_NAME;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.verifyPrivate;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({BaseWorkQueueManager.class})
public class BaseWorkQueueManagerTest {

    public static final String TOPIC_NAME = "work-queue.topic";
    private int waitCycleInterval;
    private ParallelConsumer parallelConsumerConfig;
    private SimpleWorkQueueManager workQueueManager;
    private PartitionQueueManager partitionQueueManager;
    private BaseWorkQueueManager spiedWorkQueueManager;
    private final ContextLogger logger = UnitTestUtils.createUnitTestLogger(BaseWorkQueueManagerTest.class);
    private Vertx vertx;
    private DefaultMetricRegistry metricRegistry;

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
        vertx = mock(Vertx.class);
        metricRegistry = Mockito.mock(DefaultMetricRegistry.class);
        waitCycleInterval = 5000;
        partitionQueueManager = mock(PartitionQueueManager.class);
        parallelConsumerConfig = new ParallelConsumer()
                .withWorkQueuePollingDelayMs(500)
                .withRedisPartitionLockPollingIntervalMs(5000)
                .withRedisPartitionLockTimeoutMs(30000)
                .withWaitCycleInterval(waitCycleInterval);
        workQueueManager = new SimpleWorkQueueManager(partitionQueueManager, 10, parallelConsumerConfig, metricRegistry, vertx, logger);
        spiedWorkQueueManager = spy(workQueueManager);
    }

    @Test
    public void testAssignPartitionsUpdatesPartitionsNotProcessing() throws Exception {
        Set<TopicPartition> topicPartitions = Set.of(
                new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)
        );

        spiedWorkQueueManager.assignPartitions(topicPartitions);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(workQueueManager, "partitionsNotProcessing");
        assertEquals(topicPartitions.size(), partitionsNotProcessing.size());
        assertTrue(partitionsNotProcessing.containsAll(topicPartitions));

        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
    }

    @Test
    public void testPollPartitionsNotProcessingError() throws Exception {
        when(partitionQueueManager.peekRecord(any(TopicPartition.class)))
                .thenReturn(Optional.of(mock(KafkaConsumerRecord.class)));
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
        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        TopicPartition mockTopicPartitionOne = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition mockTopicPartitionTwo = new TopicPartition(TOPIC_NAME, 1);

        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(any(TopicPartition.class))).thenReturn(Optional.empty());
        spiedWorkQueueManager.assignPartitions(Set.of(mockTopicPartitionOne, mockTopicPartitionTwo));

        TestUtils.sleep(200);

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertTrue(partitionsNotProcessing.contains(mockTopicPartitionOne));
        // Called once when partitions are assigned. Should not be called after record finishes processing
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
        Set<TopicPartition> assignedPartitions = Set.of(
                new TopicPartition(TOPIC_NAME, 0),
                new TopicPartition(TOPIC_NAME, 1)
        );
        spiedWorkQueueManager.assignPartitions(assignedPartitions);

        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.peekRecord(any(TopicPartition.class))).thenReturn(Optional.empty());
        when(partitionQueueManager.isPartitionAssigned(any(TopicPartition.class))).thenReturn(true);

        spiedWorkQueueManager.onCompletedProcessing(mockRecord);

        Set<TopicPartition> partitionsNotProcessing = Whitebox.getInternalState(spiedWorkQueueManager, "partitionsNotProcessing");
        assertEquals(2, partitionsNotProcessing.size());
        assertTrue(partitionsNotProcessing.containsAll(assignedPartitions));

        verifyPrivate(spiedWorkQueueManager).invoke("pollPartitionsNotProcessing");
        verifyPrivate(spiedWorkQueueManager, times(2)).invoke("isPartitionPollingPaused");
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
        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.reprocessRecord(any(KafkaConsumerRecord.class)))
                .thenReturn(Optional.of(topicPartition0));
        when(partitionQueueManager.peekRecord(eq(topicPartition0))).thenReturn(Optional.of(mockRecord));
        spiedWorkQueueManager.partitionsNotProcessing.clear();

        spiedWorkQueueManager.onThrottledProcessing(mockRecord);

        assertFalse(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.containsKey(topicPartition0));
        assertEquals(Long.valueOf(timerId), spiedWorkQueueManager.partitionToWaitCycleTimerId.get(topicPartition0));
        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setTimer(eq(waitCycleInterval), timerHandlerCaptor.capture());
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

        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        when(mockRecord.topic()).thenReturn(TOPIC_NAME);
        when(mockRecord.partition()).thenReturn(0);
        when(partitionQueueManager.reprocessRecord(any(KafkaConsumerRecord.class)))
                .thenReturn(Optional.of(topicPartition0));
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());

        spiedWorkQueueManager.onThrottledProcessing(mockRecord);

        assertFalse(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.containsKey(topicPartition0));
        assertEquals(Long.valueOf(timerId), spiedWorkQueueManager.partitionToWaitCycleTimerId.get(topicPartition0));
        verify(vertx).setTimer(eq(waitCycleInterval), any());

        spiedWorkQueueManager.partitionsRevoked(Set.of(topicPartition0));
        verify(vertx).cancelTimer(timerId);
        assertTrue(spiedWorkQueueManager.partitionToWaitCycleTimerId.isEmpty());
        verify(spiedWorkQueueManager, never()).onCompletedProcessing(mockRecord);
    }

    @Test
    public void testOnThrottledProcessingForUnassignedPartition() {
        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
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
        public Optional<KafkaConsumerRecord<String, String>> takeRecord(WorkClassification workClassification) {
            return Optional.empty();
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