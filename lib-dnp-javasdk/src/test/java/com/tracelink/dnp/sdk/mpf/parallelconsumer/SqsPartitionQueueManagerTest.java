/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroupRangeTypeDefinition;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.TestScheduler;
import io.vavr.collection.Stream;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_TEST_TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_TEST_TOPIC2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getKafkaConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockKafkaConsumerRecords;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockMessagePipelineWithPCEnabled;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PARTITION_PAUSE_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PARTITION_QUEUE_SIZE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static com.tracelink.kafka.client.util.TLMPFKafkaUtils.convertMPFTopicFQNToKafkaTopic;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.spy;

/**
 * Test class for SqsPartitionQueueManager
 * <p>
 * Created by Jackson Powell on 03Jul2025
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class SqsPartitionQueueManagerTest extends MPFTestBaseHelper {
    private SqsPartitionQueueManager sqsPartitionQueueManager;
    private TLMessagePipelineManager pipelineManager;
    private Vertx vertx;
    private final int maxSize = 5;
    private ContextLogger contextLogger;
    private DefaultMetricRegistry metricRegistry;
    private MPFKafkaClient mpfKafkaClient;
    private MPFSqsClient mpfSqsClient;
    private DistributionSummary summary;
    private static final String TOPIC_ONE = "test-app.test-topic-one";
    private static final String TOPIC_TWO = "test-app.test-topic-two";
    private static final String TOPIC_THREE = "test-app.test-topic-three";
    private final Set<String> topicToPoll = Set.of(
            TLMPFKafkaUtils.convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC),
            TLMPFKafkaUtils.convertMPFTopicFQNToKafkaTopic(MPF_TEST_TOPIC2));
    private final AtomicInteger partitionQueueSizeSummaryInvocationCount = new AtomicInteger(0);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", SqsPartitionQueueManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", SqsPartitionQueueManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        init();
        vertx = mock(Vertx.class);
        contextLogger = spy(UnitTestUtils.createUnitTestLogger(SqsPartitionQueueManagerTest.class));
        summary = mock(DistributionSummary.class);
        mpfKafkaClient = mock(MPFKafkaClient.class);
        when(mpfKafkaClient.getLatestOffsets(anySet())).thenReturn(Single.just(Map.of()));
        mpfSqsClient = mock(MPFSqsClient.class);
        when(mpfSqsClient.changeMessageVisibilityBatch(anyList(), anyInt())).thenReturn(Completable.complete());
        doNothing().when(summary).record(anyDouble());
        metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        doAnswer(inv -> {
            partitionQueueSizeSummaryInvocationCount.incrementAndGet();
            return summary;
        }).when(metricRegistry).summary(eq(SqsPartitionQueueManager.class), eq(PC_PARTITION_QUEUE_SIZE), anyList());
        pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getVertx()).thenReturn(vertx);
        when(pipelineManager.getContextLogger()).thenReturn(contextLogger);
        when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        when(pipelineManager.getMpfSqsClient()).thenReturn(mpfSqsClient);
        sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(getMockMessagePipelineWithPCEnabled());
    }

    @After
    public void afterEach() {
        if (Objects.nonNull(sqsPartitionQueueManager)) {
            sqsPartitionQueueManager.stop();
        }
    }

    @Test
    public void testAddRemoveQueues() {
        sqsPartitionQueueManager.partitionsAssigned(getTopicPartitions(TOPIC_ONE, 0, 14));
        sqsPartitionQueueManager.partitionsAssigned(getTopicPartitions(TOPIC_TWO, 0, 19));

        Set<TopicPartition> topicPartitions = sqsPartitionQueueManager.getAssignedPartitions();
        assertEquals(35, topicPartitions.size());
        verifyPartitions(TOPIC_ONE, 0, 14, topicPartitions);
        verifyPartitions(TOPIC_TWO, 0, 19, topicPartitions);

        Set<TopicPartition> revokedPartitions = getTopicPartitions(TOPIC_ONE, 5, 14);
        revokedPartitions.addAll(getTopicPartitions(TOPIC_TWO, 0, 19));
        sqsPartitionQueueManager.partitionsRevoked(revokedPartitions);
        topicPartitions = sqsPartitionQueueManager.getAssignedPartitions();
        assertEquals(5, topicPartitions.size());
        verifyPartitions(TOPIC_ONE, 0, 4, topicPartitions);
        sqsPartitionQueueManager.partitionsAssigned(getTopicPartitions(TOPIC_THREE, 50, 99));
        topicPartitions = sqsPartitionQueueManager.getAssignedPartitions();
        assertEquals(55, topicPartitions.size());
        verifyPartitions(TOPIC_ONE, 0, 4, topicPartitions);
        verifyPartitions(TOPIC_THREE, 50, 99, topicPartitions);

        sqsPartitionQueueManager.clearQueues();
        assertTrue(sqsPartitionQueueManager.getAssignedPartitions().isEmpty());
    }

    @Test
    public void testSeekToLatestOffsetsNoOp() {
        TopicPartition t1p0 = new TopicPartition(TOPIC_ONE, 0);
        TopicPartition t1p1 = new TopicPartition(TOPIC_ONE, 1);
        TopicPartition t2p0 = new TopicPartition(TOPIC_TWO, 0);
        TopicPartition t3p0 = new TopicPartition(TOPIC_THREE, 0);

        sqsPartitionQueueManager.partitionsAssigned(Set.of(t1p0, t1p1, t2p0, t3p0));
        getConsumerRecords(t1p0, 0, 10).forEach(sqsPartitionQueueManager::addRecord);
        getConsumerRecords(t1p1, 7, 5).forEach(sqsPartitionQueueManager::addRecord);
        getConsumerRecords(t2p0, 3, 20).forEach(sqsPartitionQueueManager::addRecord);
        getConsumerRecords(t3p0, 15, 5).forEach(sqsPartitionQueueManager::addRecord);

        assertEquals(Optional.of(0L), sqsPartitionQueueManager.peekRecord(t1p0).map(KafkaConsumerRecord::offset));
        assertEquals(Optional.of(7L), sqsPartitionQueueManager.peekRecord(t1p1).map(KafkaConsumerRecord::offset));
        assertEquals(Optional.of(3L), sqsPartitionQueueManager.peekRecord(t2p0).map(KafkaConsumerRecord::offset));
        assertEquals(Optional.of(15L), sqsPartitionQueueManager.peekRecord(t3p0).map(KafkaConsumerRecord::offset));

        sqsPartitionQueueManager.seekToLatestOffsets(Set.of(t1p0, t1p1, t2p0, t3p0))
                .test()
                .assertComplete();

        verify(mpfKafkaClient, never()).getLatestOffsets(anySet());
        assertEquals(Optional.of(0L), sqsPartitionQueueManager.peekRecord(t1p0).map(KafkaConsumerRecord::offset));
        assertEquals(Optional.of(7L), sqsPartitionQueueManager.peekRecord(t1p1).map(KafkaConsumerRecord::offset));
        assertEquals(Optional.of(3L), sqsPartitionQueueManager.peekRecord(t2p0).map(KafkaConsumerRecord::offset));
        assertEquals(Optional.of(15L), sqsPartitionQueueManager.peekRecord(t3p0).map(KafkaConsumerRecord::offset));
    }

    private List<KafkaConsumerRecord<String, String>> getConsumerRecords(TopicPartition partition,
                                                                         long startOffset,
                                                                         int numRecords) {
        return Stream.range(startOffset, startOffset + numRecords)
                .map(offset -> getKafkaConsumerRecord(partition.getTopic(), partition.getPartition(), offset))
                .collect(Collectors.toList());
    }

    @Test
    public void testAddRecordToEmptyQueueBelowMaxSize() {
        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();

        TopicPartition topicPartition = new TopicPartition(topic, partition);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        reset(contextLogger);
        Optional<TopicPartition> result = sqsPartitionQueueManager.addRecord(record);

        assertTrue(result.isEmpty());
        assertTrue(sqsPartitionQueueManager.peekRecord(topicPartition).isPresent());
        verify(contextLogger, never()).debug(anyString());
    }

    @Test
    public void testAddRecordToQueueAboveMaxSize() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueSize(2);
        SqsPartitionQueueManager sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);

        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();

        TopicPartition topicPartition = new TopicPartition(topic, partition);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        Optional<TopicPartition> result = sqsPartitionQueueManager.addRecord(record);
        assertTrue(result.isEmpty());
        result = sqsPartitionQueueManager.addRecord(record);
        assertTrue(result.isPresent());
        assertEquals(topicPartition, result.get());
        verify(contextLogger).debug(eq("Queue for partition TopicPartition{topic=topic, partition=0} has reached "
                + "size of 2 which is greater than or equal to max size of 2"));
        sqsPartitionQueueManager.stop();
    }

    @Test
    public void testAddRecordToQueueDoesNotExist() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueSize(2);
        SqsPartitionQueueManager sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);

        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();
        TopicPartition topicPartition = new TopicPartition(topic, partition);

        Optional<TopicPartition> result = sqsPartitionQueueManager.addRecord(record);
        assertTrue(result.isEmpty());
        assertTrue(sqsPartitionQueueManager.peekRecord(topicPartition).isPresent());
        sqsPartitionQueueManager.stop();
    }

    @Test
    public void testAddRecordsToMultipleTopicPartitions() {
        TopicPartition tp1 = new TopicPartition(TOPIC_ONE, 0);
        TopicPartition tp2 = new TopicPartition(TOPIC_TWO, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(tp1, tp2));

        KafkaConsumerRecord<String, String> record1 = getKafkaConsumerRecord(TOPIC_ONE, 0);
        KafkaConsumerRecord<String, String> record2 = getKafkaConsumerRecord(TOPIC_TWO, 0);

        Optional<TopicPartition> result1 = sqsPartitionQueueManager.addRecord(record1);
        Optional<TopicPartition> result2 = sqsPartitionQueueManager.addRecord(record2);

        assertTrue(result1.isEmpty());
        assertTrue(result2.isEmpty());

        assertTrue(sqsPartitionQueueManager.peekRecord(tp1).isPresent());
        assertTrue(sqsPartitionQueueManager.peekRecord(tp2).isPresent());
        assertEquals(record1, sqsPartitionQueueManager.peekRecord(tp1).get());
        assertEquals(record2, sqsPartitionQueueManager.peekRecord(tp2).get());
    }

    @Test
    public void testAddRecordToPreviouslyFullQueue() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueSize(2);
        SqsPartitionQueueManager sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        KafkaConsumerRecord<String, String> record1 = getKafkaConsumerRecord(TOPIC_ONE, 0);
        KafkaConsumerRecord<String, String> record2 = getKafkaConsumerRecord(TOPIC_ONE, 0);
        KafkaConsumerRecord<String, String> record3 = getKafkaConsumerRecord(TOPIC_ONE, 0);

        // Fill the queue
        Optional<TopicPartition> result1 = sqsPartitionQueueManager.addRecord(record1);
        Optional<TopicPartition> result2 = sqsPartitionQueueManager.addRecord(record2);

        assertTrue(result1.isEmpty());
        assertTrue(result2.isPresent());
        assertEquals(topicPartition, result2.get());

        // Remove two records to make space
        sqsPartitionQueueManager.takeRecord(topicPartition);
        sqsPartitionQueueManager.takeRecord(topicPartition);

        // Add a new record to the queue that now has space
        Optional<TopicPartition> result3 = sqsPartitionQueueManager.addRecord(record3);

        assertTrue(result3.isEmpty());
        assertEquals(1, sqsPartitionQueueManager.getAssignedPartitions().size());
        sqsPartitionQueueManager.stop();
    }

    @Test
    public void testReprocessRecord() {
        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        KafkaConsumerRecord<String, String> record2 = getMockKafkaConsumerRecords(contextLogger).get(0);

        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();

        TopicPartition topicPartition = new TopicPartition(topic, partition);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        sqsPartitionQueueManager.addRecord(record);
        sqsPartitionQueueManager.addRecord(record2);
        assertEquals(record, sqsPartitionQueueManager.takeRecord(topicPartition).map(MessageHolder::getConsumerRecord).orElse(null));
        assertEquals(record2, sqsPartitionQueueManager.peekRecord(topicPartition).orElse(null));
        Optional<TopicPartition> result = sqsPartitionQueueManager.reprocessRecord(new MessageHolder(record));

        assertTrue(result.isPresent());
        assertTrue(sqsPartitionQueueManager.peekRecord(topicPartition).isPresent());
        assertEquals(record, sqsPartitionQueueManager.takeRecord(topicPartition).map(MessageHolder::getConsumerRecord).orElse(null));
        assertEquals(record2, sqsPartitionQueueManager.peekRecord(topicPartition).orElse(null));

    }

    @Test
    public void testReprocessRecordForQueueDoesNotExist() {
        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecords(contextLogger).get(0);
        int partition = record.getDelegate().partition();
        String topic = record.getDelegate().topic();

        TopicPartition topicPartition = new TopicPartition(topic, partition);

        Optional<TopicPartition> result = sqsPartitionQueueManager.reprocessRecord(new MessageHolder(record));

        assertTrue(result.isEmpty());
        assertTrue(sqsPartitionQueueManager.peekRecord(topicPartition).isEmpty());
    }

    @Test
    public void testTakeRecordReturnsEmptyWhenQueueIsNull() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsRevoked(Set.of(topicPartition));

        Optional<MessageHolder> result = sqsPartitionQueueManager.takeRecord(topicPartition);

        assertTrue(result.isEmpty());
    }

    @Test
    public void testTakeRecordReturnsEmptyWhenQueueIsEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        Optional<MessageHolder> result = sqsPartitionQueueManager.takeRecord(topicPartition);

        assertTrue(result.isEmpty());
    }

    @Test
    public void testTakeRecordReturnsRecordWhenQueueIsNotEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        KafkaConsumerRecord<String, String> expectedRecord = getKafkaConsumerRecord(TOPIC_ONE, 0);
        sqsPartitionQueueManager.addRecord(expectedRecord);

        Optional<MessageHolder> result = sqsPartitionQueueManager.takeRecord(topicPartition);

        assertTrue(result.isPresent());
        assertEquals(expectedRecord, result.get().getConsumerRecord());
        assertTrue(sqsPartitionQueueManager.peekRecord(topicPartition).isEmpty());
    }

    @Test
    public void testTakeRecordThreadSafety() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));
        List<Completable> completables = new ArrayList<>();

        int numRecords = 1000;
        int numCompletables = 10;

        // Add records to the queue
        for (int i = 0; i < numRecords; i++) {
            KafkaConsumerRecord<String, String> record = getKafkaConsumerRecord(TOPIC_ONE, 0);
            sqsPartitionQueueManager.addRecord(record);
        }

        List<KafkaConsumerRecord<String, String>> takenRecords = new ArrayList<>();

        for (int i = 0; i < numCompletables; i++) {
            completables.add(Completable.fromAction(() -> {
                Optional<MessageHolder> record =
                        sqsPartitionQueueManager.takeRecord(topicPartition);
                while (record.isPresent()) {
                    takenRecords.add(record.get().getConsumerRecord());
                    record = sqsPartitionQueueManager.takeRecord(topicPartition);
                }
            }));
        }

        Completable.merge(completables)
                .doOnComplete(() -> {
                    assertEquals(numRecords, takenRecords.size());
                    assertTrue(sqsPartitionQueueManager.peekRecord(topicPartition).isEmpty());
                })
                .test().assertNoErrors();
    }

    @Test
    public void testPeakRecordReturnsEmptyWhenQueueIsNull() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsRevoked(Set.of(topicPartition));

        Optional<KafkaConsumerRecord<String, String>> result = sqsPartitionQueueManager.peekRecord(topicPartition);

        assertTrue(result.isEmpty());
    }

    @Test
    public void testPeekRecordReturnsEmptyWhenQueueIsEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        Optional<KafkaConsumerRecord<String, String>> result = sqsPartitionQueueManager.peekRecord(topicPartition);

        assertTrue(result.isEmpty());
    }

    @Test
    public void testPeekRecordReturnsRecordWhenQueueIsNotEmpty() {
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        KafkaConsumerRecord<String, String> expectedRecord = getKafkaConsumerRecord(TOPIC_ONE, 0);
        sqsPartitionQueueManager.addRecord(expectedRecord);

        Optional<KafkaConsumerRecord<String, String>> result = sqsPartitionQueueManager.peekRecord(topicPartition);

        assertTrue(result.isPresent());
        assertEquals(expectedRecord, result.get());
    }

    @Test
    public void testCanContinueQueueWhenSizeIsBelowThreshold() {
        int maxSize = 10;
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueSize(maxSize);
        SqsPartitionQueueManager sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        // Add records to the queue until it's just below the threshold
        int recordsToAdd = sqsPartitionQueueManager.getQueueResumeThreshold() - 1;
        for (int i = 0; i < recordsToAdd; i++) {
            KafkaConsumerRecord<String, String> record = getKafkaConsumerRecord(TOPIC_ONE, 0);
            sqsPartitionQueueManager.addRecord(record);
        }

        assertTrue(sqsPartitionQueueManager.canContinueQueue(topicPartition));
        verify(contextLogger).debug("Queue for partition TopicPartition{topic=test-app.test-topic-one, partition=0}"
                + " has been reduced to size of 4 which is equal to or less than the resume threshold of 5");
        sqsPartitionQueueManager.stop();
    }

    @Test
    public void testCanContinueQueueThresholdIsZero() {
        int maxSize = 5;
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueSize(maxSize);
        config.getParallelConsumer().setPartitionQueueResumePercentage(0);
        SqsPartitionQueueManager sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        sqsPartitionQueueManager.addRecord(getKafkaConsumerRecord(TOPIC_ONE, 0));
        assertFalse(sqsPartitionQueueManager.canContinueQueue(topicPartition));

        sqsPartitionQueueManager.takeRecord(topicPartition);

        assertTrue(sqsPartitionQueueManager.canContinueQueue(topicPartition));
        sqsPartitionQueueManager.stop();
    }

    @Test
    public void testCanContinueQueueWhenSizeIsSlightlyAboveThreshold() {
        int maxSize = 10;
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueSize(maxSize);
        SqsPartitionQueueManager sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        // Add records to the queue until it's just above the threshold
        int recordsToAdd = sqsPartitionQueueManager.getQueueResumeThreshold() + 1;
        for (int i = 0; i < recordsToAdd; i++) {
            KafkaConsumerRecord<String, String> record = getKafkaConsumerRecord(TOPIC_ONE, 0);
            sqsPartitionQueueManager.addRecord(record);
        }
        reset(contextLogger);
        assertFalse(sqsPartitionQueueManager.canContinueQueue(topicPartition));
        verify(contextLogger, never()).debug(anyString());
        sqsPartitionQueueManager.stop();
    }

    @Test
    public void testCanContinueQueueWhenQueueIsNull() {
        int maxSize = 10;
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueSize(maxSize);
        SqsPartitionQueueManager sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(new TopicPartition(TOPIC_ONE, 0)));

        TopicPartition unassignedPartition = new TopicPartition(TOPIC_TWO, 0);
        assertFalse(sqsPartitionQueueManager.canContinueQueue(unassignedPartition));
        verify(contextLogger).warn(eq("PartitionQueueManager does not have a queue for partition {}. Queue "
                + "cannot be continued"), eq(unassignedPartition));
        sqsPartitionQueueManager.stop();
    }

    @Test
    public void testRecordMetricTimer() {
        int summaryInvocationCountBefore = partitionQueueSizeSummaryInvocationCount.get();
        TopicPartition topicPartition = new TopicPartition(MPF_TEST_TOPIC, 0);
        TopicPartition topicPartition1 = new TopicPartition(MPF_TEST_TOPIC, 1);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition, topicPartition1));

        sqsPartitionQueueManager.addRecord(getKafkaConsumerRecord(MPF_TEST_TOPIC, 0));
        sqsPartitionQueueManager.addRecord(getKafkaConsumerRecord(MPF_TEST_TOPIC, 1));
        sqsPartitionQueueManager.addRecord(getKafkaConsumerRecord(MPF_TEST_TOPIC, 0));

        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setPeriodic(eq(1000L), eq(5000L), timerHandlerCaptor.capture());
        verify(metricRegistry, never()).summary(eq(PartitionQueueManager.class), eq(PC_PARTITION_QUEUE_SIZE), anyList());
        timerHandlerCaptor.getValue().handle(1234L);
        assertEquals(2, partitionQueueSizeSummaryInvocationCount.get() - summaryInvocationCountBefore);

        verify(summary).record(2.0);
        verify(summary).record(1.0);
    }

    @Test
    public void testResumePartitionTimerMetric() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueResumePercentage(90);
        config.getParallelConsumer().setPartitionQueueSize(maxSize);
        SqsPartitionQueueManager sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);
        TopicPartition topicPartition = new TopicPartition(TOPIC_ONE, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(topicPartition));

        // Add records to the queue until it's just above the threshold
        int recordsToAdd = maxSize + 1;
        for (int i = 0; i < recordsToAdd; i++) {
            KafkaConsumerRecord<String, String> record = getKafkaConsumerRecord(TOPIC_ONE, 0);
            sqsPartitionQueueManager.addRecord(record);
        }
        reset(contextLogger);
        assertFalse(sqsPartitionQueueManager.canContinueQueue(topicPartition));
        verify(contextLogger, never()).debug(anyString());

        sqsPartitionQueueManager.takeRecord(topicPartition);
        sqsPartitionQueueManager.takeRecord(topicPartition);

        doReturn(mock(Timer.class)).when(metricRegistry).timer(eq(SqsPartitionQueueManager.class), eq(PC_PARTITION_PAUSE_TIMER), anyList());
        assertTrue(sqsPartitionQueueManager.canContinueQueue(topicPartition));
        verify(metricRegistry).timer(eq(SqsPartitionQueueManager.class), eq(PC_PARTITION_PAUSE_TIMER), anyList());
        sqsPartitionQueueManager.stop();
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
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueSize(maxSize);
        config.setTopicsToPoll(List.copyOf(topicToPoll));
        SqsPartitionQueueManager sqsPgMan = new SqsPartitionQueueManager(pipelineManager);
        sqsPgMan.init(config);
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

        assertEquals("group1", sqsPgMan.getPartitionGroupNameFromTopicPartition(tp0));
        assertEquals("group1", sqsPgMan.getPartitionGroupNameFromTopicPartition(tp1));
        assertEquals("group2", sqsPgMan.getPartitionGroupNameFromTopicPartition(tp2));
        assertEquals(DEFAULT_PARTITION_GROUP, sqsPgMan.getPartitionGroupNameFromTopicPartition(tp3));
        assertEquals(DEFAULT_PARTITION_GROUP, sqsPgMan.getPartitionGroupNameFromTopicPartition(tp4));
        assertEquals(DEFAULT_PARTITION_GROUP, sqsPgMan.getPartitionGroupNameFromTopicPartition(tp5));
        sqsPgMan.stop();
    }

    @Test
    public void testMaxQueueSize() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setPartitionQueueSize(maxSize);
        SqsPartitionQueueManager sqsPgMan = new SqsPartitionQueueManager(pipelineManager);
        sqsPgMan.init(config);
        assertEquals(maxSize, sqsPgMan.getMaxQueueSize());

        config.getParallelConsumer().setPartitionQueueSize(20);
        sqsPgMan = new SqsPartitionQueueManager(pipelineManager);
        sqsPgMan.init(config);
        assertEquals(20, sqsPgMan.getMaxQueueSize());

        config.getParallelConsumer().setMaxMessageProcessingTimeInMins(60);
        sqsPgMan = new SqsPartitionQueueManager(pipelineManager);
        sqsPgMan.init(config);
        assertEquals(11, sqsPgMan.getMaxQueueSize());
        sqsPgMan.stop();
    }

    @Test
    public void testRefreshVisibilityTimeout() {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);

        TopicPartition tp1 = new TopicPartition(TOPIC_ONE, 0);
        TopicPartition tp2 = new TopicPartition(TOPIC_TWO, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(tp1, tp2));

        KafkaConsumerRecord<String, String> record1 = getKafkaConsumerRecord(TOPIC_ONE, 0);
        KafkaConsumerRecord<String, String> record2 = getKafkaConsumerRecord(TOPIC_TWO, 0);
        KafkaConsumerRecord<String, String> record3 = getKafkaConsumerRecord(TOPIC_ONE, 0);
        KafkaConsumerRecord<String, String> record4 = getKafkaConsumerRecord(TOPIC_TWO, 0);
        KafkaConsumerRecord<String, String> record5 = getKafkaConsumerRecord(TOPIC_TWO, 0);

        sqsPartitionQueueManager.addRecord(record1);
        sqsPartitionQueueManager.addRecord(record2);
        sqsPartitionQueueManager.addRecord(record3);
        sqsPartitionQueueManager.addRecord(record4);
        sqsPartitionQueueManager.addRecord(record5);

        int processingTimeout = getMockMessagePipelineWithPCEnabled().getParallelConsumer().getMaxMessageProcessingTimeInMins(); // 7
        verify(mpfSqsClient, never()).changeMessageVisibilityBatch(anyList(), anyInt());

        testScheduler.advanceTimeBy(processingTimeout, TimeUnit.MINUTES);
        ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> refreshListCaptor = ArgumentCaptor.forClass(List.class);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(refreshListCaptor.capture(), eq(processingTimeout * 2));
        List<KafkaConsumerRecord<String, String>> refreshedRecords = refreshListCaptor.getValue();
        assertEquals(5, refreshedRecords.size());
        assertTrue(refreshedRecords.containsAll(List.of(record1, record2, record3, record4, record5)));

        sqsPartitionQueueManager.takeRecord(tp1);
        sqsPartitionQueueManager.takeRecord(tp1);
        sqsPartitionQueueManager.takeRecord(tp2);
        sqsPartitionQueueManager.takeRecord(tp2);

        testScheduler.advanceTimeBy(processingTimeout, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(List.of(record5), processingTimeout * 2);

        testScheduler.advanceTimeBy(3, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(List.of(record5), processingTimeout * 2);
        config.getParallelConsumer().setPartitionQueueSize(20);
        sqsPartitionQueueManager.init(config);
        assertEquals(20, sqsPartitionQueueManager.getMaxQueueSize());
        testScheduler.advanceTimeBy(4, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(2)).changeMessageVisibilityBatch(List.of(record5), processingTimeout * 2);

        when(mpfSqsClient.changeMessageVisibilityBatch(anyList(), anyInt()))
                .thenReturn(Completable.error(new RuntimeException("Mock SQS error")))
                .thenReturn(Completable.complete());
        testScheduler.advanceTimeBy(processingTimeout * 2L, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(4)).changeMessageVisibilityBatch(List.of(record5), processingTimeout * 2);

        testScheduler.advanceTimeBy(3, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(4)).changeMessageVisibilityBatch(List.of(record5), processingTimeout * 2);
        processingTimeout = 720;
        config.getParallelConsumer().setMaxMessageProcessingTimeInMins(processingTimeout);
        sqsPartitionQueueManager.init(config);
        verify(mpfSqsClient, times(0)).changeMessageVisibilityBatch(List.of(record5), 720);
        testScheduler.advanceTimeBy(4, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(0)).changeMessageVisibilityBatch(List.of(record5), 720);
        testScheduler.advanceTimeBy(3, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(0)).changeMessageVisibilityBatch(List.of(record5), 720);
        testScheduler.advanceTimeBy(353, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(List.of(record5), 720);

        sqsPartitionQueueManager.stop();
        testScheduler.advanceTimeBy(360, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(List.of(record5), 720);
        RxJavaPlugins.reset();
    }

    @Test
    public void testStopRefreshingVisibilityTimeout() {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        ActionFetchAppMessageInfoMessagePipelineTypeDef config = getMockMessagePipelineWithPCEnabled();
        sqsPartitionQueueManager = new SqsPartitionQueueManager(pipelineManager);
        sqsPartitionQueueManager.init(config);

        TopicPartition tp1 = new TopicPartition(TOPIC_ONE, 0);
        TopicPartition tp2 = new TopicPartition(TOPIC_TWO, 0);
        sqsPartitionQueueManager.partitionsAssigned(Set.of(tp1, tp2));

        KafkaConsumerRecord<String, String> record1 = getConsumerRecord(TOPIC_ONE, 0);
        KafkaConsumerRecord<String, String> record5 = getConsumerRecord(TOPIC_TWO, 0);

        sqsPartitionQueueManager.addRecord(record1);
        sqsPartitionQueueManager.addRecord(record5);

        int processingTimeout = getMockMessagePipelineWithPCEnabled().getParallelConsumer().getMaxMessageProcessingTimeInMins(); // 7
        verify(mpfSqsClient, never()).changeMessageVisibilityBatch(anyList(), anyInt());

        testScheduler.advanceTimeBy(processingTimeout, TimeUnit.MINUTES);
        ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> refreshListCaptor = ArgumentCaptor.forClass(List.class);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(refreshListCaptor.capture(), eq(processingTimeout * 2));
        List<KafkaConsumerRecord<String, String>> refreshedRecords = refreshListCaptor.getValue();
        assertEquals(2, refreshedRecords.size());
        assertTrue(refreshedRecords.containsAll(List.of(record1, record5)));

        sqsPartitionQueueManager.takeRecord(tp1);

        testScheduler.advanceTimeBy(processingTimeout, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(List.of(record5), processingTimeout * 2);

        testScheduler.advanceTimeBy(3, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(List.of(record5), processingTimeout * 2);
        assertTrue(sqsPartitionQueueManager.peekRecord(tp2).isPresent());
        sqsPartitionQueueManager.onPipelineShutdown();
        testScheduler.advanceTimeBy(1, TimeUnit.MINUTES);
        sqsPartitionQueueManager.init(config);
        testScheduler.advanceTimeBy(3, TimeUnit.MINUTES);
        verify(mpfSqsClient, times(2)).changeMessageVisibilityBatch(List.of(record5), processingTimeout * 2);
        sqsPartitionQueueManager.onPipelineShutdown();
        assertTrue(sqsPartitionQueueManager.peekRecord(tp2).isPresent());
        testScheduler.advanceTimeBy(7, TimeUnit.MINUTES);
        assertTrue(sqsPartitionQueueManager.peekRecord(tp2).isEmpty());
        verify(mpfSqsClient, times(2)).changeMessageVisibilityBatch(List.of(record5), processingTimeout * 2);
        RxJavaPlugins.reset();
    }

    /* Utility Methods */

    private static Set<TopicPartition> getTopicPartitions(String topicName, int startIndex, int endIndex) {
        Set<TopicPartition> partitions = new HashSet<>();
        for (int i = startIndex; i <= endIndex; i++) {
            partitions.add(new TopicPartition(topicName, i));
        }
        return partitions;
    }

    private void verifyPartitions(String topic, int start, int end, Set<TopicPartition> expectedPartitions) {
        for (int i = start; i <= end; i++) {
            assertTrue(expectedPartitions.contains(new TopicPartition(topic, i)));
        }
    }
}