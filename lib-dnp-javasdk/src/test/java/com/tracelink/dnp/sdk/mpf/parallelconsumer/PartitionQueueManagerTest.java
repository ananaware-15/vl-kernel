/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroupRangeTypeDefinition;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_TEST_TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_TEST_TOPIC2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockKafkaConsumerRecords;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PARTITION_PAUSE_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PARTITION_QUEUE_SIZE_GAUGE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static com.tracelink.kafka.client.util.TLMPFKafkaUtils.convertMPFTopicFQNToKafkaTopic;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.spy;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class PartitionQueueManagerTest extends MPFTestBaseHelper {

    private PartitionQueueManager partitionQueueManager;
    private Vertx vertx;
    private final int maxSize = 5;
    private final int queueResumePercent = 50;
    private ContextLogger contextLogger;
    private DefaultMetricRegistry metricRegistry;
    private static final String TOPIC_ONE = "test-app.test-topic-one";
    private static final String TOPIC_TWO = "test-app.test-topic-two";
    private static final String TOPIC_THREE = "test-app.test-topic-three";
    private static final String PG_ONE = "testPG1";
    private static final String PG_TWO = "testPG2";
    private static final String PG_THREE = "testPG3";
    private final String consumerGroupName = "dummyConsumerGroup";
    private final Set<String> topicToPoll = Set.of(
            TLMPFKafkaUtils.convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC),
            TLMPFKafkaUtils.convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC2));

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", PartitionQueueManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", PartitionQueueManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        init();
        vertx = PowerMockito.mock(Vertx.class);
        contextLogger = spy(UnitTestUtils.createUnitTestLogger(PartitionQueueManagerTest.class));
        metricRegistry = mock(DefaultMetricRegistry.class);
        when(metricRegistry.gauge(any(Class.class), eq(PC_PARTITION_QUEUE_SIZE_GAUGE), any(), any(), any(List.class)))
                .thenReturn(mock(Gauge.class));
        partitionQueueManager = new PartitionQueueManager(maxSize, queueResumePercent, consumerGroupName, metricRegistry, topicToPoll, vertx, contextLogger);
        verify(contextLogger).debug(eq("PartitionQueueManager constructed with maxSize of {} and partitionQueueResumePercentage"
                + " of {}. Calculated queueResumeThreshold is {} records"), eq(maxSize), eq(queueResumePercent), eq(2));
    }

    @Test
    public void testAddRemoveQueues() {
        partitionQueueManager.partitionsAssigned(getTopicPartitions(TOPIC_ONE, 0, 14));
        partitionQueueManager.partitionsAssigned(getTopicPartitions(TOPIC_TWO, 0, 19));
        verify(metricRegistry, times(35)).gauge(eq(PartitionQueueManager.class), eq(PC_PARTITION_QUEUE_SIZE_GAUGE),
                any(), any(), anyList());

        Set<TopicPartition> topicPartitions = partitionQueueManager.getAssignedPartitions();
        assertEquals(35, topicPartitions.size());
        verifyPartitions(TOPIC_ONE, 0, 14, topicPartitions);
        verifyPartitions(TOPIC_TWO, 0, 19, topicPartitions);

        Set<TopicPartition> revokedPartitions = getTopicPartitions(TOPIC_ONE, 5, 14);
        revokedPartitions.addAll(getTopicPartitions(TOPIC_TWO, 0, 19));
        partitionQueueManager.partitionsRevoked(revokedPartitions);
        topicPartitions = partitionQueueManager.getAssignedPartitions();
        assertEquals(5, topicPartitions.size());
        verifyPartitions(TOPIC_ONE, 0, 4, topicPartitions);
        partitionQueueManager.partitionsAssigned(getTopicPartitions(TOPIC_THREE, 50, 99));
        verify(metricRegistry, times(85)).gauge(eq(PartitionQueueManager.class), eq(PC_PARTITION_QUEUE_SIZE_GAUGE),
                any(), any(), anyList());
        topicPartitions = partitionQueueManager.getAssignedPartitions();
        assertEquals(55, topicPartitions.size());
        verifyPartitions(TOPIC_ONE, 0, 4, topicPartitions);
        verifyPartitions(TOPIC_THREE, 50, 99, topicPartitions);

        partitionQueueManager.clearQueues();
        assertTrue(partitionQueueManager.getAssignedPartitions().isEmpty());
    }

    @Test
    public void testAddRecordToEmptyQueueBelowMaxSize() {
        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();

        TopicPartition topicPartition = new TopicPartition(topic, partition);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        reset(contextLogger);
        Optional<TopicPartition> result = partitionQueueManager.addRecord(record);

        assertTrue(result.isEmpty());
        assertTrue(partitionQueueManager.peekRecord(topicPartition).isPresent());
        verify(contextLogger, never()).debug(anyString());
    }

    @Test
    public void testAddRecordToQueueAboveMaxSize() {
        PartitionQueueManager partitionQueueManager = new PartitionQueueManager(2, queueResumePercent,
                consumerGroupName, metricRegistry, topicToPoll, vertx, contextLogger);

        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();

        TopicPartition topicPartition = new TopicPartition(topic, partition);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        Optional<TopicPartition> result = partitionQueueManager.addRecord(record);
        assertTrue(result.isEmpty());
        result = partitionQueueManager.addRecord(record);
        assertTrue(result.isPresent());
        assertEquals(topicPartition, result.get());
        verify(contextLogger).debug(eq("Queue for partition TopicPartition{topic=topic, partition=0} has reached "
                + "size of 2 which is greater than or equal to max size of 2"));
    }

    @Test
    public void testAddRecordToQueueDoesNotExist() {
        PartitionQueueManager partitionQueueManager = new PartitionQueueManager(2, queueResumePercent,
                consumerGroupName, metricRegistry, topicToPoll, vertx, contextLogger);

        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();
        TopicPartition topicPartition = new TopicPartition(topic, partition);

        Optional<TopicPartition> result = partitionQueueManager.addRecord(record);
        assertTrue(result.isEmpty());
        assertTrue(partitionQueueManager.peekRecord(topicPartition).isEmpty());
    }

    @Test
    public void testAddRecordsToMultipleTopicPartitions() {
        TopicPartition tp1 = new TopicPartition(TOPIC_ONE, 0);
        TopicPartition tp2 = new TopicPartition(TOPIC_TWO, 0);
        partitionQueueManager.partitionsAssigned(Set.of(tp1, tp2));

        KafkaConsumerRecord<String, String> record1 = getConsumerRecord(TOPIC_ONE, 0);
        KafkaConsumerRecord<String, String> record2 = getConsumerRecord(TOPIC_TWO, 0);

        Optional<TopicPartition> result1 = partitionQueueManager.addRecord(record1);
        Optional<TopicPartition> result2 = partitionQueueManager.addRecord(record2);

        assertTrue(result1.isEmpty());
        assertTrue(result2.isEmpty());

        assertTrue(partitionQueueManager.peekRecord(tp1).isPresent());
        assertTrue(partitionQueueManager.peekRecord(tp2).isPresent());
        assertEquals(record1, partitionQueueManager.peekRecord(tp1).get());
        assertEquals(record2, partitionQueueManager.peekRecord(tp2).get());
    }

    @Test
    public void testAddRecordToPreviouslyFullQueue() {
        PartitionQueueManager partitionQueueManager = new PartitionQueueManager(2, queueResumePercent,
                consumerGroupName, metricRegistry, topicToPoll, vertx, contextLogger);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        KafkaConsumerRecord<String, String> record1 = getConsumerRecord(TOPIC_ONE, 0);
        KafkaConsumerRecord<String, String> record2 = getConsumerRecord(TOPIC_ONE, 0);
        KafkaConsumerRecord<String, String> record3 = getConsumerRecord(TOPIC_ONE, 0);

        // Fill the queue
        Optional<TopicPartition> result1 = partitionQueueManager.addRecord(record1);
        Optional<TopicPartition> result2 = partitionQueueManager.addRecord(record2);

        assertTrue(result1.isEmpty());
        assertTrue(result2.isPresent());
        assertEquals(topicPartition, result2.get());

        // Remove two records to make space
        partitionQueueManager.takeRecord(topicPartition);
        partitionQueueManager.takeRecord(topicPartition);

        // Add a new record to the queue that now has space
        Optional<TopicPartition> result3 = partitionQueueManager.addRecord(record3);

        assertTrue(result3.isEmpty());
        assertEquals(1, partitionQueueManager.getAssignedPartitions().size());
    }

    @Test
    public void testReprocessRecord() {
        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        KafkaConsumerRecord<String, String> record2 = getMockKafkaConsumerRecords(contextLogger).get(0);

        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();

        TopicPartition topicPartition = new TopicPartition(topic, partition);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        partitionQueueManager.addRecord(record);
        partitionQueueManager.addRecord(record2);
        assertEquals(record, partitionQueueManager.takeRecord(topicPartition).orElse(null));
        assertEquals(record2, partitionQueueManager.peekRecord(topicPartition).orElse(null));
        Optional<TopicPartition> result = partitionQueueManager.reprocessRecord(record);

        assertTrue(result.isPresent());
        assertTrue(partitionQueueManager.peekRecord(topicPartition).isPresent());
        assertEquals(record, partitionQueueManager.takeRecord(topicPartition).orElse(null));
        assertEquals(record2, partitionQueueManager.peekRecord(topicPartition).orElse(null));

    }

    @Test
    public void testReprocessRecordForQueueDoesNotExist() {
        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();

        TopicPartition topicPartition = new TopicPartition(topic, partition);

        Optional<TopicPartition> result = partitionQueueManager.reprocessRecord(record);

        assertTrue(result.isEmpty());
        assertTrue(partitionQueueManager.peekRecord(topicPartition).isEmpty());
    }

    @Test
    public void testTakeRecordReturnsEmptyWhenQueueIsNull() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsRevoked(Set.of(topicPartition));

        Optional<KafkaConsumerRecord<String, String>> result = partitionQueueManager.takeRecord(topicPartition);

        assertTrue(result.isEmpty());
    }

    @Test
    public void testTakeRecordReturnsEmptyWhenQueueIsEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        Optional<KafkaConsumerRecord<String, String>> result = partitionQueueManager.takeRecord(topicPartition);

        assertTrue(result.isEmpty());
    }

    @Test
    public void testTakeRecordReturnsRecordWhenQueueIsNotEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        KafkaConsumerRecord<String, String> expectedRecord = getConsumerRecord(TOPIC_ONE, 0);
        partitionQueueManager.addRecord(expectedRecord);

        Optional<KafkaConsumerRecord<String, String>> result = partitionQueueManager.takeRecord(topicPartition);

        assertTrue(result.isPresent());
        assertEquals(expectedRecord, result.get());
        assertTrue(partitionQueueManager.peekRecord(topicPartition).isEmpty());
    }

    @Test
    public void testTakeRecordThreadSafety() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));
        List<Completable> completables = new ArrayList<>();

        int numRecords = 1000;
        int numCompletables = 10;

        // Add records to the queue
        for (int i = 0; i < numRecords; i++) {
            KafkaConsumerRecord<String, String> record = getConsumerRecord(TOPIC_ONE, 0);
            partitionQueueManager.addRecord(record);
        }

        List<KafkaConsumerRecord<String, String>> takenRecords = new ArrayList<>();

        for (int i = 0; i < numCompletables; i++) {
            completables.add(Completable.fromAction(() -> {
                Optional<KafkaConsumerRecord<String, String>> record =
                        partitionQueueManager.takeRecord(topicPartition);
                while (record.isPresent()) {
                    takenRecords.add(record.get());
                    record = partitionQueueManager.takeRecord(topicPartition);
                }
            }));
        }

        Completable.merge(completables)
                .doOnComplete(() -> {
                    assertEquals(numRecords, takenRecords.size());
                    assertTrue(partitionQueueManager.peekRecord(topicPartition).isEmpty());
                })
                .test().assertNoErrors();
    }

    @Test
    public void testPeakRecordReturnsEmptyWhenQueueIsNull() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsRevoked(Set.of(topicPartition));

        Optional<KafkaConsumerRecord<String, String>> result = partitionQueueManager.peekRecord(topicPartition);

        assertTrue(result.isEmpty());
    }

    @Test
    public void testPeekRecordReturnsEmptyWhenQueueIsEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        Optional<KafkaConsumerRecord<String, String>> result = partitionQueueManager.peekRecord(topicPartition);

        assertTrue(result.isEmpty());
    }

    @Test
    public void testPeekRecordReturnsRecordWhenQueueIsNotEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        KafkaConsumerRecord<String, String> expectedRecord = getConsumerRecord(TOPIC_ONE, 0);
        partitionQueueManager.addRecord(expectedRecord);

        Optional<KafkaConsumerRecord<String, String>> result = partitionQueueManager.peekRecord(topicPartition);

        assertTrue(result.isPresent());
        assertEquals(expectedRecord, result.get());
    }

    @Test
    public void testCanContinueQueueWhenSizeIsBelowThreshold() {
        int maxSize = 10;
        PartitionQueueManager partitionQueueManager = new PartitionQueueManager(maxSize, queueResumePercent,
                consumerGroupName, metricRegistry, topicToPoll, vertx, contextLogger);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        // Add records to the queue until it's just below the threshold
        int recordsToAdd = partitionQueueManager.getQueueResumeThreshold() - 1;
        for (int i = 0; i < recordsToAdd; i++) {
            KafkaConsumerRecord<String, String> record = getConsumerRecord(TOPIC_ONE, 0);
            partitionQueueManager.addRecord(record);
        }

        assertTrue(partitionQueueManager.canContinueQueue(topicPartition));
        verify(contextLogger).debug("Queue for partition TopicPartition{topic=test-app.test-topic-one, partition=0}"
                + " has been reduced to size of 4 which is equal to or less than the resume threshold of 5");
    }

    @Test
    public void testCanContinueQueueThresholdIsZero() {
        int maxSize = 5;
        PartitionQueueManager partitionQueueManager = new PartitionQueueManager(maxSize, 0,
                consumerGroupName, metricRegistry, topicToPoll, vertx, contextLogger);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        partitionQueueManager.addRecord(getConsumerRecord(TOPIC_ONE, 0));
        assertFalse(partitionQueueManager.canContinueQueue(topicPartition));

        partitionQueueManager.takeRecord(topicPartition);

        assertTrue(partitionQueueManager.canContinueQueue(topicPartition));
    }

    @Test
    public void testCanContinueQueueWhenSizeIsSlightlyAboveThreshold() {
        int maxSize = 10;
        PartitionQueueManager partitionQueueManager = new PartitionQueueManager(maxSize, queueResumePercent,
                consumerGroupName, metricRegistry, topicToPoll, vertx, contextLogger);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        // Add records to the queue until it's just above the threshold
        int recordsToAdd = partitionQueueManager.getQueueResumeThreshold() + 1;
        for (int i = 0; i < recordsToAdd; i++) {
            KafkaConsumerRecord<String, String> record = getConsumerRecord(TOPIC_ONE, 0);
            partitionQueueManager.addRecord(record);
        }
        reset(contextLogger);
        assertFalse(partitionQueueManager.canContinueQueue(topicPartition));
        verify(contextLogger, never()).debug(anyString());
    }

    @Test
    public void testCanContinueQueueWhenQueueIsNull() {
        int maxSize = 10;
        PartitionQueueManager partitionQueueManager = new PartitionQueueManager(maxSize, queueResumePercent,
                consumerGroupName, metricRegistry,  topicToPoll, vertx, contextLogger);
        partitionQueueManager.partitionsAssigned(Set.of(new TopicPartition(TOPIC_ONE, 0)));

        TopicPartition unassignedPartition = new TopicPartition(TOPIC_TWO, 0);
        assertFalse(partitionQueueManager.canContinueQueue(unassignedPartition));
        verify(contextLogger).warn(eq("PartitionQueueManager does not have a queue for partition {}. Queue "
                + "cannot be continued"), eq(unassignedPartition));
    }

    @Test
    public void testResumePartitionTimerMetric() {
        PartitionQueueManager partitionQueueManager = new PartitionQueueManager(maxSize, 90,
                consumerGroupName, metricRegistry, topicToPoll, vertx, contextLogger);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        partitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        // Add records to the queue until it's just above the threshold
        int recordsToAdd = maxSize + 1;
        for (int i = 0; i < recordsToAdd; i++) {
            KafkaConsumerRecord<String, String> record = getConsumerRecord(TOPIC_ONE, 0);
            partitionQueueManager.addRecord(record);
        }
        reset(contextLogger);
        assertFalse(partitionQueueManager.canContinueQueue(topicPartition));
        verify(contextLogger, never()).debug(anyString());

        partitionQueueManager.takeRecord(topicPartition);
        partitionQueueManager.takeRecord(topicPartition);

        when(metricRegistry.timer(eq(PartitionQueueManager.class), eq(PC_PARTITION_PAUSE_TIMER), anyList()))
                .thenReturn(mock(Timer.class));
        assertTrue(partitionQueueManager.canContinueQueue(topicPartition));
        verify(metricRegistry).timer(eq(PartitionQueueManager.class), eq(PC_PARTITION_PAUSE_TIMER), anyList());
    }

    @Test
    public void testPartitionGroupNameRetriever() {
        when(mpfConfigRetriever.getConfigForMessageTopic(eq(MPF_TEST_TOPIC)))
                .thenReturn(Single.just(new ActionFetchMessageTopicMessageTopicTypeDef()
                        .withNumberPartitions(10)
                        .withPartitionGroups(List.of(
                                new PartitionGroup()
                                        .withName("group1")
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                .withStartIndex(0)
                                                .withEndIndex(3))),
                                new PartitionGroup()
                                        .withName("group2")
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                .withStartIndex(5)
                                                .withEndIndex(5))),
                                new PartitionGroup()
                                        .withName(DEFAULT_PARTITION_GROUP)
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                        .withStartIndex(4)
                                                        .withEndIndex(4),
                                                new PartitionGroupRangeTypeDefinition()
                                                        .withStartIndex(6)
                                                        .withEndIndex(9)))
                                ))));

        PartitionQueueManager pgMan = new PartitionQueueManager(maxSize, queueResumePercent, consumerGroupName, metricRegistry, topicToPoll, vertx, contextLogger);
        TopicPartition tp0 = new TopicPartition();
        tp0.setPartition(0);
        tp0.setTopic(convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC));
        TopicPartition tp1 = new TopicPartition();
        tp1.setPartition(3);
        tp1.setTopic(convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC));
        TopicPartition tp2 = new TopicPartition();
        tp2.setPartition(5);
        tp2.setTopic(convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC));
        TopicPartition tp3 = new TopicPartition();
        tp3.setPartition(4);
        tp3.setTopic(convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC));
        TopicPartition tp4 = new TopicPartition();
        tp4.setPartition(9);
        tp4.setTopic(convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC));
        TopicPartition tp5 = new TopicPartition();
        tp5.setPartition(6);
        tp5.setTopic(convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC));

        assertEquals("group1", pgMan.getPartitionGroupNameFromTopicPartition(tp0));
        assertEquals("group1", pgMan.getPartitionGroupNameFromTopicPartition(tp1));
        assertEquals("group2", pgMan.getPartitionGroupNameFromTopicPartition(tp2));
        assertEquals(DEFAULT_PARTITION_GROUP, pgMan.getPartitionGroupNameFromTopicPartition(tp3));
        assertEquals(DEFAULT_PARTITION_GROUP, pgMan.getPartitionGroupNameFromTopicPartition(tp4));
        assertEquals(DEFAULT_PARTITION_GROUP, pgMan.getPartitionGroupNameFromTopicPartition(tp5));
    }

    @Test
    public void testPGQueueSizeMap() {
        defaultTopicPGSetup();
        PartitionQueueManager pgMan = new PartitionQueueManager(maxSize, queueResumePercent, consumerGroupName, metricRegistry, Set.of(TOPIC_ONE, TOPIC_TWO, TOPIC_THREE), vertx, contextLogger);

        Set<TopicPartition> topicPartitions = new HashSet<>();
        topicPartitions.addAll(getTopicPartitions(TOPIC_ONE, 0, 9));
        topicPartitions.addAll(getTopicPartitions(TOPIC_TWO, 0, 9));
        topicPartitions.addAll(getTopicPartitions(TOPIC_THREE, 0, 9));
        pgMan.partitionsAssigned(topicPartitions);

        Map<String, Integer> sizeMap = Whitebox.getInternalState(pgMan, "partitionGroupQueueSizeMap");

        getRecords(TOPIC_ONE, 0, 3).forEach(pgMan::addRecord);
        assertEquals(4, (int) sizeMap.get(String.join(":", TOPIC_ONE, PG_ONE)));

        getRecords(TOPIC_ONE, 5,5).forEach(pgMan::addRecord);
        getRecords(TOPIC_ONE, 5,5).forEach(pgMan::addRecord);
        assertEquals(4, (int) sizeMap.get(String.join(":", TOPIC_ONE, PG_ONE)));
        assertEquals(2, (int) sizeMap.get(String.join(":", TOPIC_ONE, PG_TWO)));

        getRecords(TOPIC_TWO, 6, 8).forEach(pgMan::addRecord);
        assertEquals(3, (int) sizeMap.get(String.join(":", TOPIC_TWO, PG_TWO)));

        getRecords(TOPIC_THREE, 6, 9).forEach(pgMan::addRecord);
        getRecords(TOPIC_THREE, 6, 9).forEach(pgMan::addRecord);
        assertEquals(8, (int) sizeMap.get(String.join(":", TOPIC_THREE, DEFAULT_PARTITION_GROUP)));

        pgMan.takeRecord(new TopicPartition(TOPIC_ONE, 3));
        pgMan.takeRecord(new TopicPartition(TOPIC_ONE, 2));
        assertEquals(2, (int) sizeMap.get(String.join(":", TOPIC_ONE, PG_ONE)));
        pgMan.takeRecord(new TopicPartition(TOPIC_ONE, 5));
        pgMan.takeRecord(new TopicPartition(TOPIC_ONE, 5));
        assertEquals(0, (int) sizeMap.get(String.join(":", TOPIC_ONE, PG_TWO)));
        pgMan.takeRecord(new TopicPartition(TOPIC_THREE, 6));
        pgMan.takeRecord(new TopicPartition(TOPIC_THREE, 6));
        assertEquals(6, (int) sizeMap.get(String.join(":", TOPIC_THREE, DEFAULT_PARTITION_GROUP)));

    }

    /* Utility Methods */

    private static Set<TopicPartition> getTopicPartitions(String topicName, int startIndex, int endIndex) {
        Set<TopicPartition> partitions = new HashSet<>();
        for (int i = startIndex; i <= endIndex; i++) {
            partitions.add(new TopicPartition(topicName, i));
        }
        return partitions;
    }

    private static Set<KafkaConsumerRecord<String, String>> getRecords(String topicName, int startIndex, int endIndex) {
        Set<KafkaConsumerRecord<String, String>> records = new HashSet<>();

        for (int i = startIndex; i <= endIndex; i++) {
            records.add(getConsumerRecord(topicName, i));
        }
        return records;
    }

    private void verifyPartitions(String topic, int start, int end, Set<TopicPartition> expectedPartitions) {
        for (int i = start; i <= end; i++) {
            assertTrue(expectedPartitions.contains(new TopicPartition(topic, i)));
        }
    }

    private void defaultTopicPGSetup() {
        when(mpfConfigRetriever.getConfigForMessageTopic(eq(TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN(TOPIC_ONE))))
                .thenReturn(Single.just(new ActionFetchMessageTopicMessageTopicTypeDef()
                        .withNumberPartitions(10)
                        .withPartitionGroups(List.of(
                                new PartitionGroup()
                                        .withName(PG_ONE)
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                .withStartIndex(0)
                                                .withEndIndex(3))),
                                new PartitionGroup()
                                        .withName(PG_TWO)
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                .withStartIndex(5)
                                                .withEndIndex(5))),
                                new PartitionGroup()
                                        .withName(DEFAULT_PARTITION_GROUP)
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                        .withStartIndex(4)
                                                        .withEndIndex(4),
                                                new PartitionGroupRangeTypeDefinition()
                                                        .withStartIndex(6)
                                                        .withEndIndex(9)))
                        ))));

        when(mpfConfigRetriever.getConfigForMessageTopic(eq(TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN(TOPIC_TWO))))
                .thenReturn(Single.just(new ActionFetchMessageTopicMessageTopicTypeDef()
                        .withNumberPartitions(10)
                        .withPartitionGroups(List.of(
                                new PartitionGroup()
                                        .withName(PG_THREE)
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                .withStartIndex(0)
                                                .withEndIndex(5))),
                                new PartitionGroup()
                                        .withName(PG_TWO)
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                .withStartIndex(6)
                                                .withEndIndex(8))),
                                new PartitionGroup()
                                        .withName(DEFAULT_PARTITION_GROUP)
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                        .withStartIndex(9)
                                                        .withEndIndex(9)))
                        ))));

        when(mpfConfigRetriever.getConfigForMessageTopic(eq(TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN(TOPIC_THREE))))
                .thenReturn(Single.just(new ActionFetchMessageTopicMessageTopicTypeDef()
                        .withNumberPartitions(10)
                        .withPartitionGroups(List.of(
                                new PartitionGroup()
                                        .withName(PG_ONE)
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                .withStartIndex(0)
                                                .withEndIndex(5))),
                                new PartitionGroup()
                                        .withName(DEFAULT_PARTITION_GROUP)
                                        .withRanges(List.of(new PartitionGroupRangeTypeDefinition()
                                                .withStartIndex(6)
                                                .withEndIndex(9)))
                        ))));
    }
}