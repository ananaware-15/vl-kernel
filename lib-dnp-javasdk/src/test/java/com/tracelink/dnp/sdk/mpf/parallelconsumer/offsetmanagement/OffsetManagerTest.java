/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MPFKafkaClient;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.DistributionSummary;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vavr.control.Try;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.kafka.common.errors.WakeupException;
import org.junit.After;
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

import javax.naming.ServiceUnavailableException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMessageHolder;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_KAFKA_COMMIT_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_REDIS_COMMIT_SIZE;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertNull;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.support.membermodification.MemberMatcher.method;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({OffsetManager.class, MPFRedisClient.class, MPFConfigRetriever.class})
public class OffsetManagerTest {

    private ContextLogger contextLogger;
    private OffsetManager offsetManager;
    private MPFKafkaClient mpfKafkaClient;
    private MPFSqsClient mpfSqsClient;
    private DefaultMetricRegistry metricRegistry;
    private DistributionSummary summary;
    private Vertx vertx;
    private final ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> commitCaptor = ArgumentCaptor.forClass(Map.class);
    private final String consumerGroupName = "dummyConsumerGroup";
    private final String OFFSET_HASH_KEY = "MPF-OFFSETS:" + consumerGroupName;
    private static MPFRedisClient mpfRedisClient;
    private ArgumentCaptor<List<String>> fieldKeyCaptor;
    private ArgumentCaptor<Map<String, String>> fieldKeyValueCaptor;
    private MPFConfigRetriever mpfConfigRetriever;
    private TopicPartition tp0;
    private TopicPartition tp1;


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", OffsetManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", OffsetManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        mpfRedisClient = mock(MPFRedisClient.class);
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFRedisClient.class, "INSTANCE", mpfRedisClient, true));
        PowerMockito.when(mpfRedisClient.rxSetMultipleHashFields(anyString(), anyMap())).thenReturn(Completable.complete());

        mpfConfigRetriever = PowerMockito.mock(MPFConfigRetriever.class);
        com.tracelink.dnp.utils.functional.Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFConfigRetriever.class, "INSTANCE", mpfConfigRetriever, true));
        PowerMockito.when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(true);

        when(mpfRedisClient.rxSetMultipleHashFields(anyString(), anyMap())).thenReturn(Completable.complete());
        when(mpfRedisClient.releaseRevokedPartitionLock(any(TopicPartition.class), anyString(), any(ContextLogger.class)))
                .thenReturn(Completable.complete());

        vertx = mock(Vertx.class);
        contextLogger = spy(UnitTestUtils.createUnitTestLogger(OffsetManagerTest.class));
        mpfKafkaClient = mock(MPFKafkaClient.class);
        when(mpfKafkaClient.getCommittedOffset(any(TopicPartition.class))).thenReturn(Maybe.empty());
        metricRegistry = mock(DefaultMetricRegistry.class);
        when(mpfKafkaClient.commitOffsets(commitCaptor.capture())).thenReturn(Completable.complete());
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.complete());
        mpfSqsClient = mock(MPFSqsClient.class);
        when(mpfSqsClient.deleteSqsMessages(anyList())).thenReturn(Completable.complete());
        offsetManager = new OffsetManager(vertx, new ParallelConsumer()
                .withMaxMessageProcessingTimeInMins(5)
                .withRedisCommitIntervalMessages(5)
                .withRedisCommitIntervalMs(500)
                .withKafkaCommitIntervalMessages(50)
                .withKafkaCommitIntervalMs(1000),
                mpfKafkaClient, mpfSqsClient, metricRegistry, consumerGroupName, contextLogger);
        offsetManager.init();
        verify(vertx).setTimer(eq(1000L), any());
        verify(vertx, times(2)).setTimer(eq(500L), any());

        summary = mock(DistributionSummary.class);
        doNothing().when(summary).record(anyDouble());
        when(metricRegistry.summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList()))
                .thenReturn(summary);
        when(metricRegistry.summary(any(Class.class), eq(PC_REDIS_COMMIT_SIZE), anyList()))
                .thenReturn(summary);

        fieldKeyCaptor = ArgumentCaptor.forClass(List.class);
        fieldKeyValueCaptor = ArgumentCaptor.forClass(Map.class);
        tp0 = new TopicPartition("topic", 0);
        tp1 = new TopicPartition("topic", 1);
    }

    @After
    public void afterEach() {
        reset(mpfRedisClient);
    }

    @Test
    public void testOnCompletedProcessingSkipsRevokedPartition() throws Exception {
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());
        TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        MessageHolder record = getMessageHolder(topicPartition.getTopic(), topicPartition.getPartition(), 10L);
        offsetManager.partitionsRevoked(Collections.singleton(topicPartition));

        offsetManager.onCompletedProcessing(record);

        Field offsetTrackerField = OffsetManager.class.getDeclaredField("offsetTracker");
        offsetTrackerField.setAccessible(true);
        Map<TopicPartition, Long> offsetTracker = (Map<TopicPartition, Long>) offsetTrackerField.get(offsetManager);
        assertFalse(offsetTracker.containsKey(topicPartition));
        verify(mpfKafkaClient, never()).commitOffsets(anyMap());
        verify(mpfRedisClient).rxSetMultipleHashFields(eq(OFFSET_HASH_KEY),
                eq(Map.of("test-topic:0", "11")));
        verify(mpfRedisClient).releaseRevokedPartitionLock(topicPartition, consumerGroupName, contextLogger);
    }

    @Test
    public void testPartitionsAssigned() {
        TopicPartition t1p0 = new TopicPartition("topic1", 0);
        TopicPartition t2p1 = new TopicPartition("topic2", 1);
        TopicPartition t3p2 = new TopicPartition("topic3", 2);
        offsetManager.partitionsRevoked(Set.of(t1p0, t2p1));

        offsetManager.partitionsAssigned(Set.of(t1p0, t3p2));

        // Verify
        Set<TopicPartition> remainingRevokedPartitions = Whitebox.getInternalState(offsetManager, "revokedPartitions");
        assertEquals(1, remainingRevokedPartitions.size());
        assertTrue(remainingRevokedPartitions.contains(t2p1));
        assertFalse(remainingRevokedPartitions.contains(t1p0));
        assertFalse(remainingRevokedPartitions.contains(t3p2));
    }

    @Test
    public void testPartitionRevokedAndReassignedBeforeCommit() throws Exception {
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());
        TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        MessageHolder record = getMessageHolder(topicPartition.getTopic(), topicPartition.getPartition(), 10L);

        // Revoke the partition
        offsetManager.partitionsRevoked(Collections.singleton(topicPartition));

        // Process a record for the revoked partition
        offsetManager.onCompletedProcessing(record);

        // Verify that the offset is not tracked
        Field offsetTrackerField = OffsetManager.class.getDeclaredField("offsetTracker");
        offsetTrackerField.setAccessible(true);
        Map<TopicPartition, Long> offsetTracker = (Map<TopicPartition, Long>) offsetTrackerField.get(offsetManager);
        assertFalse(offsetTracker.containsKey(topicPartition));

        // Reassign the partition
        offsetManager.partitionsAssigned(Collections.singleton(topicPartition));

        // Process another record for the reassigned partition
        record = getMessageHolder(topicPartition.getTopic(), topicPartition.getPartition(), 11L);
        offsetManager.onCompletedProcessing(record);

        // Verify that the offset is now tracked
        assertTrue(offsetTracker.containsKey(topicPartition));
        assertEquals(12L, offsetTracker.get(topicPartition).longValue());

        // Trigger a commit
        Whitebox.invokeMethod(offsetManager, "commitToKafkaIfNeeded");

        UnitTestUtils.sleep(200);

        verify(mpfKafkaClient).commitOffsets(commitCaptor.capture());
        Map<TopicPartition, OffsetAndMetadata> committedOffsets = commitCaptor.getValue();
        assertTrue(committedOffsets.containsKey(topicPartition));
        assertEquals(12L, committedOffsets.get(topicPartition).getOffset());
    }

    @Test
    public void testInitMethodOnlyInitsOnce() {
        List<Completable> completables = new ArrayList<>();
        OffsetManager spiedOffsetManager = spy(offsetManager);
        for (int i = 0; i < 5; i++) {
            completables.add(Completable.fromAction(() -> spiedOffsetManager.init()));
        }

        Completable.merge(completables)
                .test().awaitCount(1).assertNoErrors();

        verify(spiedOffsetManager, times(5)).init();
        verify(vertx).setTimer(eq(1000L), any());
    }

    @Test
    public void testShutDown() {
        MessageHolder record1 = getMessageHolder("topic1", 0, 10);
        MessageHolder sqsRecord1 = getMessageHolder("topic1", 0, 11, true, false);
        MessageHolder failedSqsRecord1 = getMessageHolder("topic1", 0, 12, true, true);
        MessageHolder failedKafkaRecord1 = getMessageHolder("topic1", 1, 10, false, true);

        offsetManager.onCompletedProcessing(record1);
        offsetManager.onCompletedProcessing(sqsRecord1);
        offsetManager.onCompletedProcessing(failedSqsRecord1);
        offsetManager.onCompletedProcessing(failedKafkaRecord1);

        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);

        offsetManager.shutdown()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(vertx, times(3)).cancelTimer(anyLong());
        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(mpfKafkaClient).closeKafkaConsumer();
        verify(mpfRedisClient).rxSetMultipleHashFields(eq(OFFSET_HASH_KEY), eq(Map.of("topic1:0", "11", "topic1:1", "11")));
        verify(mpfSqsClient).deleteSqsMessages(List.of(sqsRecord1.getConsumerRecord()));
    }

    @Test
    public void testShutDownNoRedis() {
        when(mpfConfigRetriever.useRedisOffsetManagement())
                .thenReturn(false);
        offsetManager = new OffsetManager(vertx, new ParallelConsumer()
                .withMaxMessageProcessingTimeInMins(5)
                .withRedisCommitIntervalMessages(5)
                .withRedisCommitIntervalMs(500)
                .withKafkaCommitIntervalMessages(50)
                .withKafkaCommitIntervalMs(1000),
                mpfKafkaClient, mpfSqsClient, metricRegistry, consumerGroupName, contextLogger);
        offsetManager.init();
        MessageHolder record1 = getMessageHolder("topic1", 0, 10);
        MessageHolder sqsRecord1 = getMessageHolder("topic1", 0, 11, true, false);
        MessageHolder failedSqsRecord1 = getMessageHolder("topic1", 0, 12, true, true);
        MessageHolder failedKafkaRecord1 = getMessageHolder("topic1", 1, 10, false, true);

        offsetManager.onCompletedProcessing(record1);
        offsetManager.onCompletedProcessing(sqsRecord1);
        offsetManager.onCompletedProcessing(failedSqsRecord1);
        offsetManager.onCompletedProcessing(failedKafkaRecord1);

        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);

        offsetManager.shutdown()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(vertx, times(2)).cancelTimer(anyLong());
        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(mpfKafkaClient).closeKafkaConsumer();
        verify(mpfRedisClient, never()).rxSetMultipleHashFields(anyString(), anyMap());
        verify(mpfSqsClient).deleteSqsMessages(List.of(sqsRecord1.getConsumerRecord()));
    }

    @Test
    public void testShutDownWakeupException() {
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.error(new WakeupException()));
        MessageHolder record1 = getMessageHolder("topic1", 0, 10);
        offsetManager.onCompletedProcessing(record1);

        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);

        offsetManager.shutdown()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(vertx, times(3)).cancelTimer(anyLong());
        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(mpfKafkaClient).closeKafkaConsumer();
    }

    @Test
    public void testShutDownException() {
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.error(new RuntimeException()));
        MessageHolder record1 = getMessageHolder("topic1", 0, 10);
        offsetManager.onCompletedProcessing(record1);

        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);

        offsetManager.shutdown()
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class);

        verify(vertx, times(3)).cancelTimer(anyLong());
        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(mpfKafkaClient).closeKafkaConsumer();
    }

    @Test
    public void testCommitFailureWakeupException() {
        when(mpfKafkaClient.commitOffsets(anyMap())).thenReturn(Completable.error(new WakeupException()));
        offsetManager = new OffsetManager(vertx, new ParallelConsumer()
                .withMaxMessageProcessingTimeInMins(2)
                .withRedisCommitIntervalMs(2000)
                .withRedisCommitIntervalMessages(5)
                .withKafkaCommitIntervalMessages(1)
                .withKafkaCommitIntervalMs(10000),
                mpfKafkaClient, mpfSqsClient, metricRegistry, consumerGroupName, contextLogger);
        offsetManager.onCompletedProcessing(getMessageHolder("topic", 0, 1));
        offsetManager.init();
        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);

        TestUtils.sleep(100);
        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList());
        verify(vertx, never()).setTimer(eq(30000L), any(Handler.class));
    }

    @Test
    public void testCommitToKafkaIfNeededCalledPeriodically() {
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());

        OffsetManager spiedOffsetManager = spy(offsetManager);

        // Capture the timer handler
        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setTimer(eq(1000L), timerHandlerCaptor.capture());
        Handler<Long> timerHandler = timerHandlerCaptor.getValue();

        // Simulate timer firing twice
        timerHandler.handle(1L);

        TestUtils.sleep(1000);

        spiedOffsetManager.onCompletedProcessing(getMessageHolder("topic", 2));

        timerHandler.handle(2L);

        TestUtils.sleep(1500);

        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(metricRegistry).summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList());
        Map<TopicPartition, OffsetAndMetadata> commitMap = commitCaptor.getValue();
        assertEquals(1, commitMap.size());
        assertEquals(commitMap.get(new TopicPartition("topic", 2)).getOffset(), 1);

        // Verify that the timer was set up again after each call
        verify(vertx, times(3)).setTimer(eq(1000L), any());
    }

    @Test
    public void testCommitToRedisIfNeededCalledPeriodically() {
        OffsetManager spiedOffsetManager = spy(offsetManager);

        // Capture the timer handler
        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx, times(2)).setTimer(eq(500L), timerHandlerCaptor.capture());
        Handler<Long> timerHandler = timerHandlerCaptor.getAllValues().get(0);

        // Simulate timer firing twice
        timerHandler.handle(1L);

        TestUtils.sleep(1000);

        spiedOffsetManager.onCompletedProcessing(getMessageHolder("topic", 2));

        timerHandler.handle(2L);

        TestUtils.sleep(1500);

        verify(mpfRedisClient).rxSetMultipleHashFields(eq(OFFSET_HASH_KEY), eq(Map.of("topic:2", "1")));
        verify(metricRegistry).summary(any(Class.class), eq(PC_REDIS_COMMIT_SIZE), anyList());

        // Verify that the timer was set up again after each call
        verify(vertx, times(4)).setTimer(eq(500L), any());
    }

    @Test
    public void testCommitToSqsIfNeededCalledPeriodically() {
        offsetManager = new OffsetManager(vertx, new ParallelConsumer()
                .withMaxMessageProcessingTimeInMins(1)
                .withRedisCommitIntervalMs(120000)
                .withRedisCommitIntervalMessages(5)
                .withKafkaCommitIntervalMessages(1)
                .withKafkaCommitIntervalMs(10000),
                mpfKafkaClient, mpfSqsClient, metricRegistry, consumerGroupName, contextLogger);
        OffsetManager spiedOffsetManager = spy(offsetManager);
        spiedOffsetManager.init();

        // Capture the timer handler
        ArgumentCaptor<Handler<Long>> timerHandlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx).setTimer(eq(60000L), timerHandlerCaptor.capture());
        Handler<Long> timerHandler = timerHandlerCaptor.getValue();

        // Simulate timer firing twice
        timerHandler.handle(1L);

        TestUtils.sleep(1000);

        MessageHolder record = getMessageHolder("topic", 2, 10L, true, false);
        spiedOffsetManager.onCompletedProcessing(record);

        MessageHolder record2 = getMessageHolder("topic", 2, 10L, true, true);
        spiedOffsetManager.onCompletedProcessing(record2);

        timerHandler.handle(2L);

        TestUtils.sleep(1500);

        verify(mpfRedisClient, never()).rxSetMultipleHashFields(eq(OFFSET_HASH_KEY), eq(Map.of("topic:2", "1")));
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_REDIS_COMMIT_SIZE), anyList());
        verify(mpfSqsClient).deleteSqsMessages(List.of(record.getConsumerRecord()));

        // Verify that the timer was set up again after each call
        verify(vertx, times(3)).setTimer(eq(60000L), any());
    }

    @Test
    public void testCommitToRedisException() {
        when(mpfRedisClient.rxSetMultipleHashFields(anyString(), anyMap()))
                .thenReturn(Completable.error(new ServiceUnavailableException()));
        offsetManager = new OffsetManager(vertx, new ParallelConsumer()
                .withMaxMessageProcessingTimeInMins(2)
                .withRedisCommitIntervalMs(2000)
                .withRedisCommitIntervalMessages(1)
                .withKafkaCommitIntervalMessages(10)
                .withKafkaCommitIntervalMs(10000),
                mpfKafkaClient, mpfSqsClient, metricRegistry, consumerGroupName, contextLogger);
        offsetManager.init();
        offsetManager.onCompletedProcessing(getMessageHolder("topic", 0, 1));
        Whitebox.setInternalState(offsetManager, "redisPollingTimerId", 1234L, OffsetManager.class);

        TestUtils.sleep(500);
        verify(mpfRedisClient).rxSetMultipleHashFields(anyString(), anyMap());
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_REDIS_COMMIT_SIZE), anyList());
        verify(contextLogger).error(eq("Error occurred during Redis commit."), any(Throwable.class));
        verify(vertx, times(3)).setTimer(eq(2000L), any(Handler.class));
    }

    @Test
    public void testOnCompletedProcessingHandlesMultipleRecordsForSameTopicPartition() {
        MessageHolder record1 = getMessageHolder("topic1", 0, 10);
        MessageHolder record2 = getMessageHolder("topic1", 0, 15);
        MessageHolder record3 = getMessageHolder("topic1", 0, 12);

        offsetManager.onCompletedProcessing(record1);
        offsetManager.onCompletedProcessing(record2);
        offsetManager.onCompletedProcessing(record3);

        Map<TopicPartition, Long> offsetTracker = Whitebox.getInternalState(offsetManager, "offsetTracker");
        TopicPartition topicPartition = new TopicPartition("topic1", 0);
        assertEquals(16L, offsetTracker.get(topicPartition).longValue());
    }

    @Test
    public void testNoCommitWhenAllOffsetsAlreadyCommitted() throws Exception {

        // Add some offsets to the tracker and mark them as committed
        TopicPartition tp1 = new TopicPartition("topic1", 0);
        TopicPartition tp2 = new TopicPartition("topic2", 1);
        Whitebox.setInternalState(offsetManager, "offsetTracker", new ConcurrentHashMap<TopicPartition, Long>() {{
            put(tp1, 100L);
            put(tp2, 200L);
        }});
        Whitebox.setInternalState(offsetManager, "kafkaCommittedOffsets", new ConcurrentHashMap<TopicPartition, Long>() {{
            put(tp1, 100L);
            put(tp2, 200L);
        }});
        Whitebox.setInternalState(offsetManager, "redisCommittedOffsets", new ConcurrentHashMap<String, Long>() {{
            put("topic1:0", 100L);
            put("topic2:1", 200L);
        }});

        // Call the methods under test
        Whitebox.invokeMethod(offsetManager, "commitToKafkaIfNeeded");
        Whitebox.invokeMethod(offsetManager, "commitToRedisIfNeeded");

        // Verify that no commit was made
        verify(mpfKafkaClient, never()).commitOffsets(anyMap());
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList());
        verify(mpfRedisClient, never()).rxSetMultipleHashFields(anyString(), anyMap());
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_REDIS_COMMIT_SIZE), anyList());
        // Verify that the timers were set again
        verify(vertx).setTimer(eq(1000L), any());
        verify(vertx, times(2)).setTimer(eq(500L), any());
    }

    @Test
    public void testCommittedOffsetsUpdatedAfterSuccessfulCommit() throws Exception {
        TopicPartition tp1 = new TopicPartition("topic1", 0);
        TopicPartition tp2 = new TopicPartition("topic2", 1);

        // Simulate some offsets in the tracker
        Map<TopicPartition, Long> offsetTrackerMock = new ConcurrentHashMap<>();
        offsetTrackerMock.put(tp1, 100L);
        offsetTrackerMock.put(tp2, 200L);
        Whitebox.setInternalState(offsetManager, "offsetTracker", offsetTrackerMock);

        // Simulate empty committed offsets
        Map<TopicPartition, Long> committedOffsetsMock = new ConcurrentHashMap<>();
        Whitebox.setInternalState(offsetManager, "kafkaCommittedOffsets", committedOffsetsMock);
        Whitebox.setInternalState(offsetManager, "redisCommittedOffsets", new ConcurrentHashMap<>());
        int commitSize = 34;
        Map<TopicPartition, AtomicInteger> commitBufferMap = new ConcurrentHashMap<>();
        commitBufferMap.put(tp1, new AtomicInteger(21));
        commitBufferMap.put(tp2, new AtomicInteger(13));
        Whitebox.setInternalState(offsetManager, "kafkaBufferSizePerPartition", commitBufferMap);

        // Call the methods under test
        Whitebox.invokeMethod(offsetManager, "commitToKafkaIfNeeded");
        Whitebox.invokeMethod(offsetManager, "commitToRedisIfNeeded");

        // Wait for async operations to complete
        TestUtils.sleep(1000);

        // Verify
        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(metricRegistry).summary(eq(OffsetManager.class), eq(PC_KAFKA_COMMIT_SIZE), anyList());
        Map<TopicPartition, OffsetAndMetadata> commitMap = commitCaptor.getValue();
        assertEquals(2, commitMap.size());
        verify(summary).record(eq(Double.valueOf(commitSize)));
        assertEquals(100L, commitMap.get(tp1).getOffset());
        assertEquals(200L, commitMap.get(tp2).getOffset());
        verify(mpfRedisClient).rxSetMultipleHashFields(eq(OFFSET_HASH_KEY), eq(Map.of("topic1:0", "100", "topic2:1", "200")));

        // Verify committedOffsets were updated
        Map<TopicPartition, Long> updatedCommittedOffsets = Whitebox.getInternalState(offsetManager, "kafkaCommittedOffsets");
        assertEquals(2, updatedCommittedOffsets.size());
        assertEquals(100L, updatedCommittedOffsets.get(tp1).longValue());
        assertEquals(200L, updatedCommittedOffsets.get(tp2).longValue());
    }

    @Test
    public void testNewRecordsArriveDuringCommit() throws Exception {
        TopicPartition tp1 = new TopicPartition("topic1", 0);
        TopicPartition tp2 = new TopicPartition("topic2", 1);

        // Simulate initial offsets
        Map<TopicPartition, Long> initialOffsets = new ConcurrentHashMap<>();
        initialOffsets.put(tp1, 100L);
        initialOffsets.put(tp2, 200L);
        Whitebox.setInternalState(offsetManager, "offsetTracker", initialOffsets);

        // Prepare for commit
        when(mpfKafkaClient.commitOffsets(anyMap())).thenAnswer(invocation -> {
            // Simulate new records arriving during commit
            offsetManager.onCompletedProcessing(getMessageHolder("topic1", 0, 150));
            offsetManager.onCompletedProcessing(getMessageHolder("topic2", 1, 250));
            return Completable.complete();
        });

        Whitebox.setInternalState(offsetManager, "kafkaTimerIsSet", new AtomicBoolean(false));
        // Trigger commit
        Whitebox.invokeMethod(offsetManager, "commitToKafkaIfNeeded");

        // Wait for async operations to complete
        TestUtils.sleep(3000);

        // Verify initial commit
        verify(mpfKafkaClient).commitOffsets(commitCaptor.capture());
        Map<TopicPartition, OffsetAndMetadata> firstCommitMap = commitCaptor.getValue();
        assertEquals(2, firstCommitMap.size());
        assertEquals(100L, firstCommitMap.get(tp1).getOffset());
        assertEquals(200L, firstCommitMap.get(tp2).getOffset());

        // Verify offsetTracker was updated with new records
        Map<TopicPartition, Long> updatedOffsetTracker = Whitebox.getInternalState(offsetManager, "offsetTracker");
        assertEquals(151L, updatedOffsetTracker.get(tp1).longValue());
        assertEquals(251L, updatedOffsetTracker.get(tp2).longValue());

        // Verify committedOffsets were updated after the commit
        Map<TopicPartition, Long> updatedCommittedOffsets = Whitebox.getInternalState(offsetManager, "kafkaCommittedOffsets");
        assertEquals(100L, updatedCommittedOffsets.get(tp1).longValue());
        assertEquals(200L, updatedCommittedOffsets.get(tp2).longValue());

        // Verify that the timer was set again for the next commit
        verify(vertx, times(2)).setTimer(eq(1000L), any());
    }

    @Test
    public void testIncrementKafkaMessageBufferWhenBufferSizeReachesCommitInterval() {
        OffsetManager spyOffsetManager = spy(offsetManager);
        spyOffsetManager.init();
        Whitebox.setInternalState(spyOffsetManager, "kafkaPollingTimerId", 123L);
        for (int i = 0; i < 50; i++) {
            spyOffsetManager.onCompletedProcessing(getMessageHolder("topic1", 0, i));
        }

        verify(vertx).cancelTimer(123L);
        verify(mpfKafkaClient).commitOffsets(anyMap());
    }

    @Test
    public void testIncrementRedisMessageBufferWhenBufferSizeReachesCommitInterval() {
        OffsetManager spyOffsetManager = spy(offsetManager);
        spyOffsetManager.init();
        Whitebox.setInternalState(spyOffsetManager, "redisPollingTimerId", 123L);
        for (int i = 0; i < 20; i++) {
            spyOffsetManager.onCompletedProcessing(getMessageHolder("topic1", 0, i));
        }

        TestUtils.sleep(500);

        verify(vertx, atLeastOnce()).cancelTimer(123L);
        verify(mpfRedisClient, times(4)).rxSetMultipleHashFields(eq(OFFSET_HASH_KEY), anyMap());
    }

    @Test
    public void testIncrementSqsMessageBufferWhenBufferSizeReachesCommitInterval() {
        OffsetManager spyOffsetManager = spy(offsetManager);
        spyOffsetManager.init();
        Whitebox.setInternalState(spyOffsetManager, "sqsPollingTimerId", 123L);
        int numCommits = 4;
        for (int i = 0; i < MPFSqsClient.MAX_SQS_BATCH_REQUEST_SIZE * numCommits; i++) {
            spyOffsetManager.onCompletedProcessing(getMessageHolder("topic1", 0, i, true, false));
        }

        TestUtils.sleep(500);

        verify(vertx, atLeastOnce()).cancelTimer(123L);
        ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> listCaptor = ArgumentCaptor.forClass(List.class);
        verify(mpfSqsClient, times(numCommits)).deleteSqsMessages(listCaptor.capture());
        assertTrue(listCaptor.getAllValues().stream().allMatch(list -> list.size() == MPFSqsClient.MAX_SQS_BATCH_REQUEST_SIZE));
    }

    @Test
    public void testPartitionRevokedSkipBuffer() {
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());
        TopicPartition t1p0 = new TopicPartition("topic1", 0);
        TopicPartition t1p1 = new TopicPartition("topic1", 1);
        TopicPartition t2p0 = new TopicPartition("topic2", 0);
        TopicPartition t2p1 = new TopicPartition("topic2", 1);
        offsetManager.partitionsAssigned(Set.of(t1p0, t1p1, t2p0, t2p1));
        offsetManager.onCompletedProcessing(getMessageHolder("topic1", 0, 100));
        offsetManager.onCompletedProcessing(getMessageHolder("topic1", 1, 200));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic2", 0, 300));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic2", 1, 400));

        offsetManager.partitionsRevoked(Set.of(new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)));

        offsetManager.onCompletedProcessing(getMessageHolder("topic1", 0, 101));
        offsetManager.onCompletedProcessing(getMessageHolder("topic1", 1, 201));
        offsetManager.onCompletedProcessing(getMessageHolder("topic2", 0, 301));
        offsetManager.onCompletedProcessing(getMessageHolder("topic2", 1, 401));

        AtomicInteger kafkaMessageBufferSize = Whitebox.getInternalState(offsetManager, "kafkaMessageBufferSize", OffsetManager.class);
        assertEquals(4, kafkaMessageBufferSize.get());
        Map<TopicPartition, Long> offsetTracker = Whitebox.getInternalState(offsetManager, "offsetTracker", OffsetManager.class);
        assertFalse(offsetTracker.containsKey(t1p0));
        assertEquals(202L, offsetTracker.get(t1p1).longValue());
        assertEquals(302L, offsetTracker.get(t2p0).longValue());
        assertFalse(offsetTracker.containsKey(t2p1));
    }

    @Test
    public void testPartitionRevokedCommitToRedis() {
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());
        TopicPartition t1p0 = new TopicPartition("topic1", 0);
        TopicPartition t1p1 = new TopicPartition("topic1", 1);
        TopicPartition t2p0 = new TopicPartition("topic2", 0);
        TopicPartition t2p1 = new TopicPartition("topic2", 1);
        offsetManager.partitionsAssigned(Set.of(t1p0, t1p1, t2p0, t2p1));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic1", 0, 100));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic1", 1, 200));

        offsetManager.partitionsRevoked(Set.of(new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)));
        verify(mpfRedisClient, times(1)).rxSetMultipleHashFields(eq(OFFSET_HASH_KEY), fieldKeyValueCaptor.capture());
        Map<String, String> committedRedisOffsets = fieldKeyValueCaptor.getValue();
        assertEquals(1, committedRedisOffsets.size());
        assertEquals("101", committedRedisOffsets.get("topic1:0"));

        verify(mpfKafkaClient, never()).commitOffsets(anyMap());
        verify(mpfRedisClient, never()).rxReleaseLock(anyString(), anyLong());

        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic1", 0, 101));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic1", 1, 201));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic2", 0, 301));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic2", 1, 401));

        AtomicInteger redisMessageBufferSize = Whitebox.getInternalState(offsetManager, "redisMessageBufferSize", OffsetManager.class);
        assertEquals(3, redisMessageBufferSize.get());
        AtomicInteger kafkaMessageBufferSize = Whitebox.getInternalState(offsetManager, "kafkaMessageBufferSize", OffsetManager.class);
        assertEquals(3, kafkaMessageBufferSize.get());
        Map<TopicPartition, Long> offsetTracker = Whitebox.getInternalState(offsetManager, "offsetTracker", OffsetManager.class);
        assertFalse(offsetTracker.containsKey(t1p0));
        assertEquals(202L, offsetTracker.get(t1p1).longValue());
        assertEquals(302L, offsetTracker.get(t2p0).longValue());
        assertFalse(offsetTracker.containsKey(t2p1));
        verify(mpfRedisClient, times(3)).rxSetMultipleHashFields(eq(OFFSET_HASH_KEY), fieldKeyValueCaptor.capture());
        verify(mpfKafkaClient, never()).commitOffsets(anyMap());
        List<Map<String, String>> fieldKeyValues = fieldKeyValueCaptor.getAllValues();
        assertTrue(fieldKeyValues.stream().anyMatch(map -> "102".equals(map.get("topic1:0"))));
        assertTrue(fieldKeyValues.stream().anyMatch(map -> "402".equals(map.get("topic2:1"))));

        verify(mpfRedisClient).releaseRevokedPartitionLock(t1p0, consumerGroupName, contextLogger);
        verify(mpfRedisClient).releaseRevokedPartitionLock(t2p1, consumerGroupName, contextLogger);
        verify(metricRegistry, times(3)).summary(any(Class.class), eq(PC_REDIS_COMMIT_SIZE), anyList());
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList());
        verify(summary, times(3)).record(eq(1.0d));
    }

    @Test
    public void testPartitionRevokedNoRedis() {
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());
        when(mpfConfigRetriever.useRedisOffsetManagement())
                .thenReturn(false);
        TopicPartition t1p0 = new TopicPartition("topic1", 0);
        TopicPartition t1p1 = new TopicPartition("topic1", 1);
        TopicPartition t2p0 = new TopicPartition("topic2", 0);
        TopicPartition t2p1 = new TopicPartition("topic2", 1);
        offsetManager.partitionsAssigned(Set.of(t1p0, t1p1, t2p0, t2p1));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic1", 0, 100));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic1", 1, 200));

        offsetManager.partitionsRevoked(Set.of(new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)));

        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic1", 0, 101));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic1", 1, 201));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic2", 0, 301));
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic2", 1, 401));

        AtomicInteger redisMessageBufferSize = Whitebox.getInternalState(offsetManager, "redisMessageBufferSize", OffsetManager.class);
        assertEquals(0, redisMessageBufferSize.get());
        AtomicInteger kafkaMessageBufferSize = Whitebox.getInternalState(offsetManager, "kafkaMessageBufferSize", OffsetManager.class);
        assertEquals(3, kafkaMessageBufferSize.get());
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_REDIS_COMMIT_SIZE), anyList());
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList());
        verify(summary, never()).record(anyDouble());

        verify(mpfRedisClient, never()).rxSetMultipleHashFields(anyString(), anyMap());
        verify(mpfRedisClient, never()).rxReleaseLock(anyString(), anyLong());
        verify(mpfKafkaClient, never()).commitOffsets(anyMap());
    }

    @Test
    public void testGetLatestOffsets() {
        String topicName = "testGetLatestOffsets";
        when(mpfRedisClient.rxGetMultiHashFieldValue(anyString(), anyList()))
                .thenReturn(Single.just(Collections.emptyMap()));
        Set<TopicPartition> assignedPartitions = Set.of(new TopicPartition(topicName, 0), new TopicPartition(topicName, 1));
        offsetManager.partitionsAssigned(assignedPartitions);
        for (int i = 1; i <= 10; i++) {
            offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder(topicName, i % 2, i));
        }

        offsetManager.getLatestOffsets(assignedPartitions)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> 11L == val.get(new TopicPartition(topicName, 0)))
                .assertValue(val -> 10L == val.get(new TopicPartition(topicName, 1)));

        verify(mpfRedisClient).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
        List<String> fieldKeys = fieldKeyCaptor.getValue();
        assertTrue(fieldKeys.contains(topicName + ":0"));
        assertTrue(fieldKeys.contains(topicName + ":1"));
    }

    @Test
    public void testGetLatestOffsetsRedisContainsLaterOffsets() {
        String topicName = "testGetLatestOffsetsRedisContainsLaterOffsets";
        when(mpfRedisClient.rxGetMultiHashFieldValue(anyString(), anyList()))
                .thenReturn(Single.just(Map.of(topicName + ":0", "11", topicName + ":1", "20")));
        Set<TopicPartition> assignedPartitions = Set.of(new TopicPartition(topicName, 0), new TopicPartition(topicName, 1));
        offsetManager.partitionsAssigned(assignedPartitions);
        for (int i = 1; i <= 10; i++) {
            offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder(topicName, i % 2, i));
        }
        TopicPartition tp0 = new TopicPartition(topicName, 0);
        TopicPartition tp1 = new TopicPartition(topicName, 1);
        AtomicInteger kafkaMessageBufferSize = Whitebox.getInternalState(offsetManager, "kafkaMessageBufferSize", OffsetManager.class);
        Map<TopicPartition, AtomicInteger> kafkaBufferSizePerPartition = Whitebox.getInternalState(offsetManager, "kafkaBufferSizePerPartition", OffsetManager.class);
        assertEquals(10, kafkaMessageBufferSize.get());
        assertEquals(5, kafkaBufferSizePerPartition.get(tp0).get());
        assertEquals(5, kafkaBufferSizePerPartition.get(tp1).get());

        offsetManager.getLatestOffsets(assignedPartitions)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> 11L == val.get(tp0))
                .assertValue(val -> 20L == val.get(tp1));

        verify(mpfRedisClient).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
        List<String> fieldKeys = fieldKeyCaptor.getValue();
        assertTrue(fieldKeys.contains(topicName + ":0"));
        assertTrue(fieldKeys.contains(topicName + ":1"));
        assertEquals(20, kafkaMessageBufferSize.get());
        // 11 - 11 = 0
        assertEquals(5, kafkaBufferSizePerPartition.get(tp0).get());
        // 20 - 10 = 10
        assertEquals(15, kafkaBufferSizePerPartition.get(tp1).get());
    }

    @Test
    public void testGetLatestOffsetsRedisContainsLaterOffsetsThanKafka() {
        String topicName = "testGetLatestOffsetsRedisContainsLaterOffsetsThanKafka";
        when(mpfRedisClient.rxGetMultiHashFieldValue(anyString(), anyList()))
                .thenReturn(Single.just(Map.of(topicName + ":0", "11", topicName + ":1", "20")));
        Set<TopicPartition> assignedPartitions = Set.of(new TopicPartition(topicName, 0), new TopicPartition(topicName, 1));
        offsetManager.partitionsAssigned(assignedPartitions);
        TopicPartition tp0 = new TopicPartition(topicName, 0);
        TopicPartition tp1 = new TopicPartition(topicName, 1);
        when(mpfKafkaClient.getCommittedOffset(tp0))
                .thenReturn(Maybe.just(11L));
        when(mpfKafkaClient.getCommittedOffset(tp1))
                .thenReturn(Maybe.just(10L));

        AtomicInteger kafkaMessageBufferSize = Whitebox.getInternalState(offsetManager, "kafkaMessageBufferSize", OffsetManager.class);
        Map<TopicPartition, AtomicInteger> kafkaBufferSizePerPartition = Whitebox.getInternalState(offsetManager, "kafkaBufferSizePerPartition", OffsetManager.class);
        assertEquals(0, kafkaMessageBufferSize.get());

        offsetManager.getLatestOffsets(assignedPartitions)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> 11L == val.get(tp0))
                .assertValue(val -> 20L == val.get(tp1));

        verify(mpfRedisClient).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
        List<String> fieldKeys = fieldKeyCaptor.getValue();
        assertTrue(fieldKeys.contains(topicName + ":0"));
        assertTrue(fieldKeys.contains(topicName + ":1"));
        assertEquals(10, kafkaMessageBufferSize.get());
        assertNull(kafkaBufferSizePerPartition.get(tp0));
        assertEquals(10, kafkaBufferSizePerPartition.get(tp1).get());
    }

    @Test
    public void testGetLatestOffsetsRedisContainsEarlierOffsets() {
        when(mpfRedisClient.rxGetMultiHashFieldValue(anyString(), anyList()))
                .thenReturn(Single.just(Map.of("topic:0", "10", "topic:1", "10")));
        Set<TopicPartition> assignedPartitions = Set.of(new TopicPartition("topic", 0), new TopicPartition("topic", 1));
        offsetManager.partitionsAssigned(assignedPartitions);
        for (int i = 1; i <= 10; i++) {
            offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic", i % 2, i));
        }

        TestObserver<Map<TopicPartition, Long>> testObserver = offsetManager.getLatestOffsets(assignedPartitions).test();
        Map<TopicPartition, Long> offsetMap = testObserver.awaitCount(1).values().get(0);
        assertEquals(Long.valueOf(11), offsetMap.get(new TopicPartition("topic", 0)));
        assertEquals(Long.valueOf(10), offsetMap.get(new TopicPartition("topic", 1)));

        verify(mpfRedisClient).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
        List<String> fieldKeys = fieldKeyCaptor.getValue();
        assertTrue(fieldKeys.contains("topic:0"));
        assertTrue(fieldKeys.contains("topic:1"));
    }

    @Test
    public void testGetLatestOffsetsRedisContainsEarlierOffsetsThanKafka() {
        when(mpfRedisClient.rxGetMultiHashFieldValue(anyString(), anyList()))
                .thenReturn(Single.just(Map.of("topic:0", "11", "topic:1", "20")));
        Set<TopicPartition> assignedPartitions = Set.of(tp0, tp1);
        offsetManager.partitionsAssigned(assignedPartitions);
        for (int i = 1; i <= 10; i++) {
            offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic", i % 2, i));
        }

        when(mpfKafkaClient.getCommittedOffset(tp0))
                .thenReturn(Maybe.just(15L));
        when(mpfKafkaClient.getCommittedOffset(tp1))
                .thenReturn(Maybe.just(30L));

        TestObserver<Map<TopicPartition, Long>> testObserver = offsetManager.getLatestOffsets(assignedPartitions).test();
        Map<TopicPartition, Long> offsetMap = testObserver.awaitCount(1).values().get(0);
        assertEquals(Long.valueOf(15), offsetMap.get(tp0));
        assertEquals(Long.valueOf(30), offsetMap.get(tp1));

        verify(mpfRedisClient).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
        List<String> fieldKeys = fieldKeyCaptor.getValue();
        assertTrue(fieldKeys.contains("topic:0"));
        assertTrue(fieldKeys.contains("topic:1"));
    }

    @Test
    public void testGetLatestOffsetsRedisError() {
        when(mpfRedisClient.rxGetMultiHashFieldValue(anyString(), anyList()))
                .thenReturn(Single.error(new ServiceUnavailableException()));
        Set<TopicPartition> assignedPartitions = Set.of(new TopicPartition("topic", 0), new TopicPartition("topic", 1));
        offsetManager.partitionsAssigned(assignedPartitions);
        for (int i = 1; i <= 10; i++) {
            offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic", i % 2, i));
        }

        TestObserver<Map<TopicPartition, Long>> testObserver = offsetManager.getLatestOffsets(assignedPartitions).test().awaitCount(1);
        Map<TopicPartition, Long> offsetMap = testObserver.awaitCount(1).values().get(0);
        assertEquals(Long.valueOf(11), offsetMap.get(new TopicPartition("topic", 0)));
        assertEquals(Long.valueOf(10), offsetMap.get(new TopicPartition("topic", 1)));

        verify(mpfRedisClient).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
        List<String> fieldKeys = fieldKeyCaptor.getValue();
        assertTrue(fieldKeys.contains("topic:0"));
        assertTrue(fieldKeys.contains("topic:1"));
    }

    @Test
    public void testGetLatestOffsetsKafkaError() {
        when(mpfKafkaClient.getCommittedOffset(any(TopicPartition.class)))
                .thenReturn(Maybe.error(new ServiceUnavailableException()));
        Set<TopicPartition> assignedPartitions = Set.of(tp0, tp1);
        offsetManager.partitionsAssigned(assignedPartitions);
        offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic", 0, 10L));

        TestObserver<Map<TopicPartition, Long>> testObserver = offsetManager.getLatestOffsets(assignedPartitions).test().awaitCount(1);
        Map<TopicPartition, Long> offsetMap = testObserver.awaitCount(1).values().get(0);
        assertEquals(Long.valueOf(11), offsetMap.get(tp0));
        assertEquals(1 , offsetMap.size());

        verify(mpfRedisClient).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
        List<String> fieldKeys = fieldKeyCaptor.getValue();
        assertTrue(fieldKeys.contains("topic:0"));
        assertFalse(fieldKeys.contains("topic:1"));
    }

    @Test
    public void testGetLatestOffsetsKafkaErrorNoMemOffsets() {
        when(mpfKafkaClient.getCommittedOffset(any(TopicPartition.class)))
                .thenReturn(Maybe.error(new ServiceUnavailableException()));
        Set<TopicPartition> assignedPartitions = Set.of(tp0, tp1);
        offsetManager.partitionsAssigned(assignedPartitions);

        TestObserver<Map<TopicPartition, Long>> testObserver = offsetManager.getLatestOffsets(assignedPartitions).test().awaitCount(1);
        Map<TopicPartition, Long> offsetMap = testObserver.awaitCount(1).values().get(0);
        assertTrue(offsetMap.isEmpty());

        verify(mpfRedisClient, never()).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
    }

    @Test
    public void testGetLatestOffsetsNoKafkaOrMemOffsets() {
        when(mpfKafkaClient.getCommittedOffset(any(TopicPartition.class)))
                .thenReturn(Maybe.empty());
        Set<TopicPartition> assignedPartitions = Set.of(tp0, tp1);
        offsetManager.partitionsAssigned(assignedPartitions);

        TestObserver<Map<TopicPartition, Long>> testObserver = offsetManager.getLatestOffsets(assignedPartitions).test().awaitCount(1);
        Map<TopicPartition, Long> offsetMap = testObserver.awaitCount(1).values().get(0);
        assertTrue(offsetMap.isEmpty());

        verify(mpfRedisClient, never()).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
    }

    @Test
    public void testGetLatestOffsetsNoRedisOffsets() {
        when(mpfRedisClient.rxGetMultiHashFieldValue(anyString(), anyList()))
                .thenReturn(Single.just(Map.of()));
        Set<TopicPartition> assignedPartitions = Set.of(tp0, tp1);
        offsetManager.partitionsAssigned(assignedPartitions);
        for (int i = 1; i <= 10; i++) {
            offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder("topic", i % 2, i));
        }

        when(mpfKafkaClient.getCommittedOffset(tp0))
                .thenReturn(Maybe.just(1L));
        when(mpfKafkaClient.getCommittedOffset(tp1))
                .thenReturn(Maybe.just(30L));
        offsetManager.partitionsAssigned(assignedPartitions);

        TestObserver<Map<TopicPartition, Long>> testObserver = offsetManager.getLatestOffsets(assignedPartitions).test().awaitCount(1);
        Map<TopicPartition, Long> offsetMap = testObserver.awaitCount(1).values().get(0);
        assertEquals(Long.valueOf(11), offsetMap.get(tp0));
        assertEquals(Long.valueOf(30), offsetMap.get(tp1));

        verify(mpfRedisClient).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
        List<String> fieldKeys = fieldKeyCaptor.getValue();
        assertTrue(fieldKeys.contains("topic:0"));
        assertTrue(fieldKeys.contains("topic:1"));
    }

    @Test
    public void testGetLatestOffsetsNumberFormatException() {
        mockStatic(MPFRedisClient.class);
        when(MPFRedisClient.getInstance()).thenReturn(mpfRedisClient);
        String topicName = "testGetLatestOffsetsNumberFormatException";
        when(mpfRedisClient.rxGetMultiHashFieldValue(anyString(), anyList()))
                .thenReturn(Single.just(Map.of(topicName + ":0", "NaN", topicName + ":1", "20")));
        Set<TopicPartition> assignedPartitions = Set.of(new TopicPartition(topicName, 0), new TopicPartition(topicName, 1));
        offsetManager.partitionsAssigned(assignedPartitions);
        for (int i = 1; i <= 10; i++) {
            offsetManager.onCompletedProcessing(MPFBaseUtil.getMessageHolder(topicName, i % 2, i));
        }

        offsetManager.getLatestOffsets(assignedPartitions).test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> 11L == val.get(new TopicPartition(topicName, 0)))
                .assertValue(val -> 20L == val.get(new TopicPartition(topicName, 1)));


        verify(mpfRedisClient).rxGetMultiHashFieldValue(eq(OFFSET_HASH_KEY), fieldKeyCaptor.capture());
        List<String> fieldKeys = fieldKeyCaptor.getValue();
        assertTrue(fieldKeys.contains(topicName + ":0"));
        assertTrue(fieldKeys.contains(topicName + ":1"));
    }

    @Test
    public void testSetCommitTimerRaceCondition() throws Exception {
        OffsetManager spy = spy(offsetManager);

        TopicPartition tp1 = new TopicPartition("topic1", 0);
        TopicPartition tp2 = new TopicPartition("topic2", 1);
        Whitebox.setInternalState(spy, "offsetTracker", new ConcurrentHashMap<TopicPartition, Long>() {{
            put(tp1, 100L);
            put(tp2, 200L);
        }});
        Whitebox.setInternalState(spy, "kafkaTimerIsSet", new AtomicBoolean(false));

        PowerMockito.when(spy, method(OffsetManager.class, "commitToKafkaIfNeeded"))
                .withNoArguments()
                .thenAnswer(invocation -> {
                    assertFalse(((AtomicBoolean) Whitebox.getInternalState(spy, "kafkaTimerIsSet")).get());
                    return null;
                });

        Whitebox.invokeMethod(spy, "setKafkaCommitTimer", 100L);

        ArgumentCaptor<Handler<Long>> handlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx, atLeastOnce()).setTimer(anyLong(), handlerCaptor.capture());
        handlerCaptor.getValue().handle(1234L);
    }
}