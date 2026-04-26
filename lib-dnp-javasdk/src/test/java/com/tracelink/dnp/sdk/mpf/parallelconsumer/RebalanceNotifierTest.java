/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement.OffsetManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SimpleWorkQueueManager;
import io.vertx.kafka.client.common.TopicPartition;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.InOrder;

import java.util.HashSet;
import java.util.Set;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

public class RebalanceNotifierTest {

    private RebalanceNotifier rebalanceNotifier;
    private PartitionQueueManager partitionQueueManager;
    private BaseWorkQueueManager workQueueManager;
    private ProcessingManager processingManager;
    private OffsetManager offsetManager;
    private ParallelKafkaConsumer parallelKafkaConsumer;
    private MPFConfigRetriever mpfConfigRetriever;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", RebalanceNotifierTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", RebalanceNotifierTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        partitionQueueManager = mock(PartitionQueueManager.class);
        workQueueManager = mock(BaseWorkQueueManager.class);
        processingManager = mock(ProcessingManager.class);
        offsetManager = mock(OffsetManager.class);
        parallelKafkaConsumer = mock(ParallelKafkaConsumer.class);
        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.revokeBeforeReassigningPartitionToSameConsumer()).thenReturn(true);
        MPFConfigRetriever.setInstance(mpfConfigRetriever);

        rebalanceNotifier = new RebalanceNotifier(partitionQueueManager, workQueueManager, processingManager,
                offsetManager, parallelKafkaConsumer);
    }

    @Test
    public void partitionsAssignedTest() {
        Set<WorkClassification> processorClasses = Set.of(new WorkClassification(SimpleWorkQueueManager.SIMPLE_CLASS_NAME, 10));
        when(workQueueManager.getProcessorClassifications()).thenReturn(processorClasses);

        Set<TopicPartition> partitions = getTopicPartitions();
        rebalanceNotifier.onPartitionsAssigned(partitions);

        verify(offsetManager).partitionsAssigned(eq(partitions));
        verify(partitionQueueManager).partitionsAssigned(eq(partitions));
        verify(workQueueManager).assignPartitions(eq(partitions));
        verify(processingManager).startProcessing(eq(processorClasses));

        verify(offsetManager, never()).partitionsRevoked(eq(partitions));
        verify(parallelKafkaConsumer, never()).partitionsRevoked(eq(partitions));
        verify(partitionQueueManager, never()).partitionsRevoked(eq(partitions));
        verify(workQueueManager, never()).partitionsRevoked(eq(partitions));
        verify(processingManager, never()).partitionsRevoked(eq(partitions));
        verify(mpfConfigRetriever, never()).revokeBeforeReassigningPartitionToSameConsumer();
    }

    @Test
    public void partitionsReassignedTest() {
        Set<WorkClassification> processorClasses =
                Set.of(new WorkClassification(SimpleWorkQueueManager.SIMPLE_CLASS_NAME, 10));
        when(workQueueManager.getProcessorClassifications()).thenReturn(processorClasses);

        Set<TopicPartition> initialPartitions = Set.of(
                new TopicPartition("test-app.test-topic", 0),
                new TopicPartition("test-app.test-topic", 1),
                new TopicPartition("test-app.test-topic", 2),
                new TopicPartition("test-app.test-topic", 5),
                new TopicPartition("test-app-2.test-topic", 4));
        InOrder inOrder = inOrder(offsetManager, parallelKafkaConsumer, partitionQueueManager, workQueueManager,
                processingManager, mpfConfigRetriever);
        rebalanceNotifier.onPartitionsAssigned(initialPartitions);
        inOrder.verify(offsetManager).partitionsAssigned(eq(initialPartitions));
        inOrder.verify(partitionQueueManager).partitionsAssigned(eq(initialPartitions));
        inOrder.verify(workQueueManager).assignPartitions(eq(initialPartitions));
        inOrder.verify(processingManager).startProcessing(eq(processorClasses));
        verify(mpfConfigRetriever, never()).revokeBeforeReassigningPartitionToSameConsumer();

        Set<TopicPartition> initialRevokedPartitions = Set.of(
                new TopicPartition("test-app.test-topic", 2),
                new TopicPartition("test-app-2.test-topic", 4));
        rebalanceNotifier.onPartitionsRevoked(initialRevokedPartitions);
        inOrder.verify(offsetManager).partitionsRevoked(eq(initialRevokedPartitions));
        inOrder.verify(parallelKafkaConsumer).partitionsRevoked(eq(initialRevokedPartitions));
        inOrder.verify(partitionQueueManager).partitionsRevoked(eq(initialRevokedPartitions));
        inOrder.verify(workQueueManager).partitionsRevoked(eq(initialRevokedPartitions));
        inOrder.verify(processingManager).partitionsRevoked(eq(initialRevokedPartitions));

        Set<TopicPartition> reassignedPartitions = Set.of(
                new TopicPartition("test-app.test-topic", 1),
                new TopicPartition("test-app.test-topic", 2),
                new TopicPartition("test-app.test-topic", 5),
                new TopicPartition("test-app-2.test-topic", 4));
        Set<TopicPartition> overlappingPartitions = Set.of(new TopicPartition("test-app.test-topic", 1),
                new TopicPartition("test-app.test-topic", 5));

        rebalanceNotifier.onPartitionsAssigned(reassignedPartitions);
        inOrder.verify(mpfConfigRetriever).revokeBeforeReassigningPartitionToSameConsumer();
        inOrder.verify(offsetManager).partitionsRevoked(eq(overlappingPartitions));
        inOrder.verify(parallelKafkaConsumer).partitionsRevoked(eq(overlappingPartitions));
        inOrder.verify(partitionQueueManager).partitionsRevoked(eq(overlappingPartitions));
        inOrder.verify(workQueueManager).partitionsRevoked(eq(overlappingPartitions));
        inOrder.verify(processingManager).partitionsRevoked(eq(overlappingPartitions));
        inOrder.verify(offsetManager).partitionsAssigned(eq(reassignedPartitions));
        inOrder.verify(partitionQueueManager).partitionsAssigned(eq(reassignedPartitions));
        inOrder.verify(workQueueManager).assignPartitions(eq(reassignedPartitions));
        inOrder.verify(processingManager).startProcessing(eq(processorClasses));
    }

    @Test
    public void partitionsReassignedTest_disabledFeatureFlag() {
        when(mpfConfigRetriever.revokeBeforeReassigningPartitionToSameConsumer()).thenReturn(false);
        Set<WorkClassification> processorClasses =
                Set.of(new WorkClassification(SimpleWorkQueueManager.SIMPLE_CLASS_NAME, 10));
        when(workQueueManager.getProcessorClassifications()).thenReturn(processorClasses);

        Set<TopicPartition> initialPartitions = Set.of(
                new TopicPartition("test-app.test-topic", 0),
                new TopicPartition("test-app.test-topic", 1),
                new TopicPartition("test-app.test-topic", 2),
                new TopicPartition("test-app.test-topic", 5),
                new TopicPartition("test-app-2.test-topic", 4));
        InOrder inOrder = inOrder(offsetManager, parallelKafkaConsumer, partitionQueueManager, workQueueManager,
                processingManager, mpfConfigRetriever);
        rebalanceNotifier.onPartitionsAssigned(initialPartitions);
        inOrder.verify(offsetManager).partitionsAssigned(eq(initialPartitions));
        inOrder.verify(partitionQueueManager).partitionsAssigned(eq(initialPartitions));
        inOrder.verify(workQueueManager).assignPartitions(eq(initialPartitions));
        inOrder.verify(processingManager).startProcessing(eq(processorClasses));

        Set<TopicPartition> initialRevokedPartitions = Set.of(
                new TopicPartition("test-app.test-topic", 2),
                new TopicPartition("test-app-2.test-topic", 4));
        rebalanceNotifier.onPartitionsRevoked(initialRevokedPartitions);
        inOrder.verify(offsetManager).partitionsRevoked(eq(initialRevokedPartitions));
        inOrder.verify(parallelKafkaConsumer).partitionsRevoked(eq(initialRevokedPartitions));
        inOrder.verify(partitionQueueManager).partitionsRevoked(eq(initialRevokedPartitions));
        inOrder.verify(workQueueManager).partitionsRevoked(eq(initialRevokedPartitions));
        inOrder.verify(processingManager).partitionsRevoked(eq(initialRevokedPartitions));

        Set<TopicPartition> reassignedPartitions = Set.of(
                new TopicPartition("test-app.test-topic", 1),
                new TopicPartition("test-app.test-topic", 2),
                new TopicPartition("test-app.test-topic", 5),
                new TopicPartition("test-app-2.test-topic", 4));

        rebalanceNotifier.onPartitionsAssigned(reassignedPartitions);
        inOrder.verify(mpfConfigRetriever).revokeBeforeReassigningPartitionToSameConsumer();
        inOrder.verify(offsetManager).partitionsAssigned(eq(reassignedPartitions));
        inOrder.verify(partitionQueueManager).partitionsAssigned(eq(reassignedPartitions));
        inOrder.verify(workQueueManager).assignPartitions(eq(reassignedPartitions));
        inOrder.verify(processingManager).startProcessing(eq(processorClasses));
        inOrder.verifyNoMoreInteractions();
    }

    @Test
    public void partitionsRevokedTest() {
        Set<TopicPartition> partitions = getTopicPartitions();
        rebalanceNotifier.onPartitionsRevoked(partitions);

        verify(partitionQueueManager).partitionsRevoked(eq(partitions));
        verify(workQueueManager).partitionsRevoked(eq(partitions));
        verify(processingManager).partitionsRevoked(eq(partitions));
        verify(offsetManager).partitionsRevoked(eq(partitions));
        verify(parallelKafkaConsumer).partitionsRevoked(eq(partitions));
    }

    private static Set<TopicPartition> getTopicPartitions() {
        Set<TopicPartition> partitions = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            partitions.add(new TopicPartition("test-app.test-topic", i));
        }
        return partitions;
    }
}