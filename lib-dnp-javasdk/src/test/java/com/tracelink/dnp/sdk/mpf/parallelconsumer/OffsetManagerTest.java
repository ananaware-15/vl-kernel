/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.DistributionSummary;
import io.reactivex.Completable;
import io.reactivex.observers.TestObserver;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.WakeupException;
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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_KAFKA_COMMIT_SIZE;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static junit.framework.TestCase.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.verifyPrivate;
import static org.powermock.api.support.membermodification.MemberMatcher.method;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({OffsetManager.class})
public class OffsetManagerTest {

    private ContextLogger contextLogger;
    private OffsetManager offsetManager;
    private MPFKafkaClient mpfKafkaClient;
    private DefaultMetricRegistry metricRegistry;
    private DistributionSummary summary;
    private Vertx vertx;
    private final ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> commitCaptor = ArgumentCaptor.forClass(Map.class);
    private final String consumerGroupName = "dummyConsumerGroup";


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
    public void beforeEach() {
        vertx = mock(Vertx.class);
        contextLogger = UnitTestUtils.createUnitTestLogger(OffsetManagerTest.class);
        mpfKafkaClient = mock(MPFKafkaClient.class);
        metricRegistry = mock(DefaultMetricRegistry.class);
        when(mpfKafkaClient.commitOffsets(commitCaptor.capture())).thenReturn(Completable.complete());
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.complete());
        offsetManager = new OffsetManager(vertx, new ParallelConsumer()
                .withKafkaCommitIntervalMessages(50)
                .withKafkaCommitIntervalMs(1000), mpfKafkaClient, metricRegistry, consumerGroupName, contextLogger);
        offsetManager.init(() -> {});
        verify(vertx).setTimer(eq(1000L), any());

        summary = mock(DistributionSummary.class);
        doNothing().when(summary).record(anyDouble());
        when(metricRegistry.summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList()))
                .thenReturn(summary);
    }

    @Test
    public void testOnCompletedProcessingSkipsRevokedPartition() throws Exception {
        KafkaConsumerRecord<String, String> record = mock(KafkaConsumerRecord.class);
        TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        when(record.topic()).thenReturn(topicPartition.getTopic());
        when(record.partition()).thenReturn(topicPartition.getPartition());
        when(record.offset()).thenReturn(10L);

        offsetManager.partitionsRevoked(Collections.singleton(topicPartition));

        offsetManager.onCompletedProcessing(record);

        Field offsetTrackerField = OffsetManager.class.getDeclaredField("offsetTracker");
        offsetTrackerField.setAccessible(true);
        Map<TopicPartition, Long> offsetTracker = (Map<TopicPartition, Long>) offsetTrackerField.get(offsetManager);
        assertFalse(offsetTracker.containsKey(topicPartition));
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
        TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        KafkaConsumerRecord<String, String> record = mock(KafkaConsumerRecord.class);
        when(record.topic()).thenReturn(topicPartition.getTopic());
        when(record.partition()).thenReturn(topicPartition.getPartition());
        when(record.offset()).thenReturn(10L);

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
        when(record.offset()).thenReturn(11L);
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
            completables.add(Completable.fromAction(() -> spiedOffsetManager.init(() -> {})));
        }

        Completable.merge(completables)
                .test().awaitCount(1).assertNoErrors();

        verify(spiedOffsetManager, times(5)).init(any(Runnable.class));
        verify(vertx).setTimer(eq(1000L), any());
    }

    @Test
    public void testShutDown() {
        KafkaConsumerRecord<String, String> record1 = getConsumerRecord("topic1", 0, 10);

        offsetManager.onCompletedProcessing(record1);

        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);

        offsetManager.shutdown()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(vertx).cancelTimer(anyLong());
        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(mpfKafkaClient).closeKafkaConsumer();
    }

    @Test
    public void testShutDownWakeupException() {
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.error(new WakeupException()));
        KafkaConsumerRecord<String, String> record1 = getConsumerRecord("topic1", 0, 10);
        offsetManager.onCompletedProcessing(record1);

        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);

        offsetManager.shutdown()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(vertx).cancelTimer(anyLong());
        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(mpfKafkaClient).closeKafkaConsumer();
    }

    @Test
    public void testShutDownException() {
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.error(new RuntimeException()));
        KafkaConsumerRecord<String, String> record1 = getConsumerRecord("topic1", 0, 10);
        offsetManager.onCompletedProcessing(record1);

        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);

        offsetManager.shutdown()
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class);

        verify(vertx).cancelTimer(anyLong());
        verify(mpfKafkaClient).commitOffsets(anyMap());
        verify(mpfKafkaClient).closeKafkaConsumer();
    }

    @Test
    public void testCommitFailureThreshold() {
        when(mpfKafkaClient.commitOffsets(anyMap())).thenReturn(Completable.error(new KafkaException()));
        offsetManager = new OffsetManager(vertx, new ParallelConsumer()
                .withKafkaCommitIntervalMessages(1)
                .withKafkaCommitIntervalMs(10000), mpfKafkaClient, metricRegistry, consumerGroupName, contextLogger);
        AtomicBoolean invoked = new AtomicBoolean(false);
        offsetManager.init(() -> invoked.set(true));
        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);
        for (int i = 1; i <= 5; i++) {
            offsetManager.onCompletedProcessing(getConsumerRecord("topic", 0, i));
            TestUtils.sleep(100);
            AtomicInteger failureCount = Whitebox.getInternalState(offsetManager, "commitFailureCount", OffsetManager.class);
            if (i < 5) {
                assertEquals(i, failureCount.get());
            } else {
                assertEquals(0, failureCount.get());
            }
        }
        verify(mpfKafkaClient, times(5)).commitOffsets(anyMap());
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList());
        assertTrue(invoked.get());
        verify(vertx).setTimer(eq(30000L), any(Handler.class));
    }

    @Test
    public void testCommitFailureWakeupException() {
        when(mpfKafkaClient.commitOffsets(anyMap())).thenReturn(Completable.error(new WakeupException()));
        offsetManager = new OffsetManager(vertx, new ParallelConsumer()
                .withKafkaCommitIntervalMessages(1)
                .withKafkaCommitIntervalMs(10000), mpfKafkaClient, metricRegistry, consumerGroupName, contextLogger);
        offsetManager.onCompletedProcessing(getConsumerRecord("topic", 0, 1));
        offsetManager.init(() -> {});
        Whitebox.setInternalState(offsetManager, "kafkaPollingTimerId", 1234L, OffsetManager.class);

        TestUtils.sleep(100);
        AtomicInteger failureCount = Whitebox.getInternalState(offsetManager, "commitFailureCount", OffsetManager.class);
        assertEquals(0, failureCount.get());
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

        spiedOffsetManager.onCompletedProcessing(getConsumerRecord("topic", 2));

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
    public void testOnCompletedProcessingHandlesMultipleRecordsForSameTopicPartition() {
        KafkaConsumerRecord<String, String> record1 = getConsumerRecord("topic1", 0, 10);
        KafkaConsumerRecord<String, String> record2 = getConsumerRecord("topic1", 0, 15);
        KafkaConsumerRecord<String, String> record3 = getConsumerRecord("topic1", 0, 12);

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
        Whitebox.setInternalState(offsetManager, "committedOffsets", new ConcurrentHashMap<TopicPartition, Long>() {{
            put(tp1, 100L);
            put(tp2, 200L);
        }});

        // Call the method under test
        Whitebox.invokeMethod(offsetManager, "commitToKafkaIfNeeded");

        // Verify that no commit was made
        verify(mpfKafkaClient, never()).commitOffsets(anyMap());
        verify(metricRegistry, never()).summary(any(Class.class), eq(PC_KAFKA_COMMIT_SIZE), anyList());

        // Verify that the timer was set again
        verify(vertx).setTimer(eq(1000L), any());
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
        Whitebox.setInternalState(offsetManager, "committedOffsets", committedOffsetsMock);
        int commitSize = 34;
        Whitebox.setInternalState(offsetManager, "kafkaMessageBufferSize", new AtomicInteger(commitSize));

        // Call the method under test
        Whitebox.invokeMethod(offsetManager, "commitToKafkaIfNeeded");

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

        // Verify committedOffsets were updated
        Map<TopicPartition, Long> updatedCommittedOffsets = Whitebox.getInternalState(offsetManager, "committedOffsets");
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
            offsetManager.onCompletedProcessing(getConsumerRecord("topic1", 0, 150));
            offsetManager.onCompletedProcessing(getConsumerRecord("topic2", 1, 250));
            return Completable.complete();
        });

        Whitebox.setInternalState(offsetManager, "timerIsSet", new AtomicBoolean(false));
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
        Map<TopicPartition, Long> updatedCommittedOffsets = Whitebox.getInternalState(offsetManager, "committedOffsets");
        assertEquals(100L, updatedCommittedOffsets.get(tp1).longValue());
        assertEquals(200L, updatedCommittedOffsets.get(tp2).longValue());

        // Verify that the timer was set again for the next commit
        verify(vertx, times(2)).setTimer(eq(1000L), any());
    }

    @Test
    public void testIncrementKafkaMessageBufferWhenBufferSizeReachesCommitInterval() throws Exception {
        OffsetManager spyOffsetManager = spy(offsetManager);
        spyOffsetManager.init(() -> {});
        Whitebox.setInternalState(spyOffsetManager, "kafkaPollingTimerId", 123L);
        for (int i = 0; i < 50; i++) {
            spyOffsetManager.onCompletedProcessing(getConsumerRecord("topic1", 0, i));
        }

        verify(vertx).cancelTimer(123L);
        verifyPrivate(spyOffsetManager, times(50)).invoke("incrementKafkaMessageBuffer");
        verifyPrivate(spyOffsetManager).invoke("commitLatestOffsetsToKafka");
    }

    @Test
    public void testPartitionRevokedSkipBuffer() {
        TopicPartition t1p0 = new TopicPartition("topic1", 0);
        TopicPartition t1p1 = new TopicPartition("topic1", 1);
        TopicPartition t2p0 = new TopicPartition("topic2", 0);
        TopicPartition t2p1 = new TopicPartition("topic2", 1);
        offsetManager.partitionsAssigned(Set.of(t1p0, t1p1, t2p0, t2p1));
        offsetManager.onCompletedProcessing(getConsumerRecord("topic1", 0, 100));
        offsetManager.onCompletedProcessing(getConsumerRecord("topic1", 1, 200));
        offsetManager.onCompletedProcessing(getConsumerRecord("topic2", 0, 300));
        offsetManager.onCompletedProcessing(getConsumerRecord("topic2", 1, 400));

        offsetManager.partitionsRevoked(Set.of(new TopicPartition("topic1", 0),
                new TopicPartition("topic2", 1)));

        offsetManager.onCompletedProcessing(getConsumerRecord("topic1", 0, 101));
        offsetManager.onCompletedProcessing(getConsumerRecord("topic1", 1, 201));
        offsetManager.onCompletedProcessing(getConsumerRecord("topic2", 0, 301));
        offsetManager.onCompletedProcessing(getConsumerRecord("topic2", 1, 401));

        AtomicInteger kafkaMessageBufferSize = Whitebox.getInternalState(offsetManager, "kafkaMessageBufferSize", OffsetManager.class);
        assertEquals(6, kafkaMessageBufferSize.get());
        Map<TopicPartition, Long> offsetTracker = Whitebox.getInternalState(offsetManager, "offsetTracker", OffsetManager.class);
        assertFalse(offsetTracker.containsKey(t1p0));
        assertEquals(202L, offsetTracker.get(t1p1).longValue());
        assertEquals(302L, offsetTracker.get(t2p0).longValue());
        assertFalse(offsetTracker.containsKey(t2p1));
    }

    @Test
    public void testGetLatestOffsets() {
        for (int i = 1; i <= 10; i++) {
            offsetManager.onCompletedProcessing(getConsumerRecord("topic", i % 2, i));
        }

        TestObserver<Map<TopicPartition, Long>> testObserver = offsetManager.getLatestOffsets().test();
        Map<TopicPartition, Long> offsetMap = testObserver.awaitCount(1).values().get(0);
        assertEquals(Long.valueOf(11), offsetMap.get(new TopicPartition("topic", 0)));
        assertEquals(Long.valueOf(10), offsetMap.get(new TopicPartition("topic", 1)));
    }

    @Test
    public void testInitConsumerRunnableNull() {
        try {
            offsetManager.init(null);
            fail();
        } catch (IllegalArgumentException e) {
            assertEquals(OffsetManager.RECREATE_CONSUMER_RUNNABLE_IS_NULL, e.getMessage());
        }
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
        Whitebox.setInternalState(spy, "timerIsSet", new AtomicBoolean(false));

        PowerMockito.when(spy, method(OffsetManager.class, "commitToKafkaIfNeeded"))
                .withNoArguments()
                .thenAnswer(invocation -> {
                    assertFalse(((AtomicBoolean) Whitebox.getInternalState(spy, "timerIsSet")).get());
                    return null;
                });

        Whitebox.invokeMethod(spy, "setCommitTimer", 100L);

        ArgumentCaptor<Handler<Long>> handlerCaptor = ArgumentCaptor.forClass(Handler.class);
        verify(vertx, atLeastOnce()).setTimer(anyLong(), handlerCaptor.capture());
        handlerCaptor.getValue().handle(1234L);
    }
}