/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues;

import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.Counter;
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
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORKER_QUEUE_SIZE;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static org.elasticsearch.mock.orig.Mockito.never;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class SimpleWorkQueueManagerTest {

    public static final String TOPIC_NAME = "work-queue.topic";
    private SimpleWorkQueueManager workQueueManager;
    private PartitionQueueManager partitionQueueManager;
    private Vertx vertx;
    private DefaultMetricRegistry metricRegistry;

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
        metricRegistry = mock(DefaultMetricRegistry.class);
        partitionQueueManager = mock(PartitionQueueManager.class);
        workQueueManager = new SimpleWorkQueueManager(partitionQueueManager, 10, 500,
                vertx, metricRegistry, UnitTestUtils.createUnitTestLogger(SimpleWorkQueueManagerTest.class));
    }

    @Test
    public void testTakeRecordReturnsEmptyOptionalWhenWorkQueueIsEmpty() {
        Optional<KafkaConsumerRecord<String, String>> result = workQueueManager
                .takeRecord(workQueueManager.getSimpleWorkClassification());
        assertTrue(result.isEmpty());
    }

    @Test
    public void testTakeRecordReturnsEmptyOptionalWhenPartitionQueueManagerReturnsEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, 0);
        KafkaConsumerRecord<String, String> expectedRecord = getConsumerRecord(TOPIC_NAME, 0);
        workQueueManager.assignPartitions(Set.of(topicPartition));
        workQueueManager.queuePartitionForProcessing(expectedRecord, topicPartition);

        when(partitionQueueManager.takeRecord(topicPartition)).thenReturn(Optional.empty());

        Optional<KafkaConsumerRecord<String, String>> result = workQueueManager
                .takeRecord(workQueueManager.getSimpleWorkClassification());

        assertTrue(result.isEmpty());
        verify(partitionQueueManager, atLeastOnce()).takeRecord(topicPartition);
    }

    @Test
    public void testTakeRecordReturnNonEmptyOptional() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, 0);
        KafkaConsumerRecord<String, String> expectedRecord = getConsumerRecord(TOPIC_NAME, 0);
        workQueueManager.assignPartitions(Set.of(topicPartition));

        when(partitionQueueManager.takeRecord(topicPartition)).thenReturn(Optional.of(expectedRecord));
        when(partitionQueueManager.peekRecord(topicPartition)).thenReturn(Optional.of(expectedRecord));

        TestUtils.sleep(1000);

        Optional<KafkaConsumerRecord<String, String>> result = workQueueManager
                .takeRecord(workQueueManager.getSimpleWorkClassification());

        assertTrue(result.isPresent());
        assertEquals(expectedRecord, result.get());
        verify(partitionQueueManager, atLeastOnce()).takeRecord(topicPartition);
        verify(partitionQueueManager, atLeastOnce()).peekRecord(topicPartition);
    }

    @Test
    public void testPartitionsRevokedRemovesPartitionsFromWorkQueue() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition partition4 = new TopicPartition(TOPIC_NAME, 3);

        workQueueManager.assignPartitions(Set.of(partition1, partition2, partition3));
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 0), partition1);
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 1), partition2);
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 2), partition3);
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 3), partition4);

        Set<TopicPartition> revokedPartitions = Set.of(partition1, partition3, partition4);
        workQueueManager.partitionsRevoked(revokedPartitions);

        ConcurrentLinkedQueue<TopicPartition> workQueue =
                Whitebox.getInternalState(workQueueManager, "workQueue", BaseWorkQueueManager.class);
        assertEquals(1, workQueue.size());
        assertTrue(workQueue.contains(partition2));
        assertFalse(workQueue.contains(partition1));
        assertFalse(workQueue.contains(partition3));
        assertFalse(workQueue.contains(partition4));

        workQueueManager.clearQueues();
        assertTrue(workQueue.isEmpty());
    }

    @Test
    public void testPauseResumeQueue() {
        TopicPartition t1p0 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition t1p1 = new TopicPartition(TOPIC_NAME, 1);

        when(partitionQueueManager.takeRecord(t1p0)).thenReturn(Optional.of(getConsumerRecord(TOPIC_NAME, 0)));
        when(partitionQueueManager.takeRecord(t1p1)).thenReturn(Optional.of(getConsumerRecord(TOPIC_NAME, 1)));
        when(partitionQueueManager.peekRecord(t1p0)).thenReturn(Optional.of(getConsumerRecord(TOPIC_NAME, 0)));
        when(partitionQueueManager.peekRecord(t1p1)).thenReturn(Optional.of(getConsumerRecord(TOPIC_NAME, 1)));

        workQueueManager.assignPartitions(Set.of(t1p0, t1p1));

        UnitTestUtils.sleep(2000);

        assertTrue(workQueueManager.takeRecord(workQueueManager.getSimpleWorkClassification()).isPresent());

        workQueueManager.pauseWorkQueues();

        assertTrue(workQueueManager.takeRecord(workQueueManager.getSimpleWorkClassification()).isEmpty());

        workQueueManager.resumeWorkQueues();

        assertTrue(workQueueManager.takeRecord(workQueueManager.getSimpleWorkClassification()).isPresent());
    }

    @Test
    public void testRecordMetricTimer() {
        TopicPartition partition1 = new TopicPartition(TOPIC_NAME, 0);
        TopicPartition partition2 = new TopicPartition(TOPIC_NAME, 1);
        TopicPartition partition3 = new TopicPartition(TOPIC_NAME, 2);
        TopicPartition partition4 = new TopicPartition(TOPIC_NAME, 3);

        workQueueManager.assignPartitions(Set.of(partition1, partition2, partition3));
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 0), partition1);
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 1), partition2);
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 2), partition3);
        workQueueManager.queuePartitionForProcessing(getConsumerRecord(TOPIC_NAME, 3), partition4);

        Counter mockCounter = mock(Counter.class);
        Mockito.doNothing().when(mockCounter).increment(anyDouble());
        when(metricRegistry.counter(eq(SimpleWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList())).thenReturn(mockCounter);

        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setPeriodic(eq(5000L), timerHandlerCaptor.capture());

        verify(metricRegistry, never()).counter(eq(SimpleWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList());

        timerHandlerCaptor.getValue().handle(1234L);
        verify(metricRegistry, times(1)).counter(eq(SimpleWorkQueueManager.class), eq(PC_WORKER_QUEUE_SIZE), anyList());
        verify(mockCounter, times(1)).increment(eq(4.0));
    }
}