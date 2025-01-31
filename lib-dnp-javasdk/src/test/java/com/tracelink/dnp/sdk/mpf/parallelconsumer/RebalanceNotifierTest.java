/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SimpleWorkQueueManager;
import io.reactivex.Single;
import io.vertx.kafka.client.common.TopicPartition;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class RebalanceNotifierTest {

    private RebalanceNotifier rebalanceNotifier;
    private PartitionQueueManager partitionQueueManager;
    private BaseWorkQueueManager workQueueManager;
    private ProcessingManager processingManager;
    private OffsetManager offsetManager;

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

        rebalanceNotifier = new RebalanceNotifier(partitionQueueManager, workQueueManager, processingManager, offsetManager);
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
    }

    @Test
    public void partitionsRevokedTest() {
        Set<TopicPartition> partitions = getTopicPartitions();
        rebalanceNotifier.onPartitionsRevoked(partitions);

        verify(partitionQueueManager).partitionsRevoked(eq(partitions));
        verify(workQueueManager).partitionsRevoked(eq(partitions));
        verify(processingManager).partitionsRevoked(eq(partitions));
        verify(offsetManager).partitionsRevoked(eq(partitions));
    }

    @Test
    public void getLatestOffsetTest() {
        when(offsetManager.getLatestOffsets())
                .thenReturn(Single.just(Map.of(new TopicPartition("test-app.test-topic", 0), 5L)));
        rebalanceNotifier.getLatestOffsets();

        verify(offsetManager).getLatestOffsets();
    }

    private static Set<TopicPartition> getTopicPartitions() {
        Set<TopicPartition> partitions = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            partitions.add(new TopicPartition("test-app.test-topic", i));
        }
        return partitions;
    }
}