/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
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
@PrepareForTest({OffsetManager.class})
public class OffsetManagerTest {


    private ContextLogger contextLogger;
    private OffsetManager offsetManager;
    private Vertx vertx;
    private io.vertx.kafka.client.consumer.KafkaConsumer consumerDelegate;
    private KafkaConsumer<String, String> kafkaConsumer;
    private ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> commitCaptor = ArgumentCaptor.forClass(Map.class);
    private TopicPartition t1p0 = new TopicPartition("t1", 0);
    private TopicPartition t2p0 = new TopicPartition("t2", 0);
    private TopicPartition t1p1 = new TopicPartition("t1", 1);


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
        offsetManager = new OffsetManager(vertx, new ParallelConsumer()
                .withKafkaCommitIntervalMessages(50)
                .withKafkaCommitIntervalMs(1000), contextLogger);
        kafkaConsumer = mock(KafkaConsumer.class);
        consumerDelegate = mock(io.vertx.kafka.client.consumer.KafkaConsumer.class);
        when(kafkaConsumer.getDelegate()).thenReturn(consumerDelegate);
        when(kafkaConsumer.rxAssignment()).thenReturn(Single.just(Set.of(t1p0, t2p0, t1p1)));
        when(kafkaConsumer.rxCommitted(eq(t1p0))).thenReturn(Single.just(new OffsetAndMetadata(101, "")));
        when(kafkaConsumer.rxCommitted(eq(t1p1))).thenReturn(Single.just(new OffsetAndMetadata(201, "")));
        when(kafkaConsumer.rxCommitted(eq(t2p0))).thenReturn(Single.just(new OffsetAndMetadata(301, "")));
        when(kafkaConsumer.rxBeginningOffsets(eq(t1p0))).thenReturn(Single.just(100L));
        when(kafkaConsumer.rxBeginningOffsets(eq(t1p1))).thenReturn(Single.just(202L));
        when(kafkaConsumer.rxBeginningOffsets(eq(t2p0))).thenReturn(Single.just(250L));
        when(consumerDelegate.commit(commitCaptor.capture())).thenReturn(Future.succeededFuture());
        offsetManager.init(kafkaConsumer);
    }

    @Test
    public void testGetLatestOffsets() {
        offsetManager.getLatestOffsets()
                .test()
                .assertNoErrors()
                .assertValue(offsetMap -> 101L == offsetMap.get(t1p0))
                .assertValue(offsetMap -> 202L == offsetMap.get(t1p1))
                .assertValue(offsetMap -> 301L == offsetMap.get(t2p0));

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer).rxCommitted(eq(t1p0));
        verify(kafkaConsumer).rxCommitted(eq(t1p1));
        verify(kafkaConsumer).rxCommitted(eq(t2p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p1));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t2p0));
    }

    @Test
    public void testGetLatestOffsetsAssignmentError() {
        when(kafkaConsumer.rxAssignment()).thenReturn(Single.error(new RuntimeException("Error getting assignment")));
        offsetManager.getLatestOffsets()
                .test()
                .assertNoErrors()
                .assertValue(Map::isEmpty);

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer, never()).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxBeginningOffsets(any(TopicPartition.class));
    }

    @Test
    public void testGetLatestOffsetsCommittedError() {
        when(kafkaConsumer.rxCommitted(any(TopicPartition.class)))
                .thenReturn(Single.error(new RuntimeException("Error getting assignment")));
        offsetManager.getLatestOffsets()
                .test()
                .assertNoErrors()
                .assertValue(Map::isEmpty);

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer, times(3)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxBeginningOffsets(any(TopicPartition.class));
    }

    @Test
    public void testGetLatestOffsetsBeginningOffsetError() {
        when(kafkaConsumer.rxBeginningOffsets(eq(t1p0)))
                .thenThrow(new RuntimeException("Error getting beginning offset"));
                //.thenReturn(Single.error(new RuntimeException("Error getting beginning offset")));
        offsetManager.getLatestOffsets()
                .test()
                .assertNoErrors()
                .assertValue(offsetMap -> Objects.isNull(offsetMap.get(t1p0)))
                .assertValue(offsetMap -> 202L == offsetMap.get(t1p1))
                .assertValue(offsetMap -> 301L == offsetMap.get(t2p0));

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer, times(3)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, times(3)).rxBeginningOffsets(any(TopicPartition.class));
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

        verify(consumerDelegate).commit(commitCaptor.capture());
        Map<TopicPartition, OffsetAndMetadata> committedOffsets = commitCaptor.getValue();
        assertTrue(committedOffsets.containsKey(topicPartition));
        assertEquals(12L, committedOffsets.get(topicPartition).getOffset());
    }

    @Test
    public void testInitMethodSetsUpKafkaConsumerAndTimer() {
        // Verify that the KafkaConsumer is set
        assertEquals(kafkaConsumer, Whitebox.getInternalState(offsetManager, "kafkaConsumer", OffsetManager.class));

        // Verify that the timer is set up correctly
        verify(vertx).setTimer(eq(1000L), any());
    }

    @Test
    public void testInitMethodOnlyInitsOnce() {
        List<Completable> completables = new ArrayList<>();
        OffsetManager spiedOffsetManager = spy(offsetManager);
        for (int i = 0; i < 5; i++) {
            completables.add(Completable.fromAction(() -> spiedOffsetManager.init(kafkaConsumer)));
        }

        Completable.merge(completables)
                .test().awaitCount(1).assertNoErrors();

        verify(spiedOffsetManager, times(5)).init(eq(kafkaConsumer));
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
        verify(consumerDelegate).commit(anyMap());
    }

    @Test
    public void testCommitToKafkaIfNeededCalledPeriodically() throws Exception {
//        long testInterval = 5000L;
        //Whitebox.setInternalState(offsetManager, "kafkaCommitIntervalMs", testInterval);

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

        TestUtils.sleep(1000);

        verify(consumerDelegate).commit(any(Map.class));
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
        verify(consumerDelegate, never()).commit(any(Map.class));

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

        // Call the method under test
        Whitebox.invokeMethod(offsetManager, "commitToKafkaIfNeeded");

        // Wait for async operations to complete
        TestUtils.sleep(1000);

        // Verify
        verify(consumerDelegate).commit(any(Map.class));
        Map<TopicPartition, OffsetAndMetadata> commitMap = commitCaptor.getValue();
        assertEquals(2, commitMap.size());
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
        when(consumerDelegate.commit(any(Map.class))).thenAnswer(invocation -> {
            // Simulate new records arriving during commit
            offsetManager.onCompletedProcessing(getConsumerRecord("topic1", 0, 150));
            offsetManager.onCompletedProcessing(getConsumerRecord("topic2", 1, 250));
            return Future.succeededFuture();
        });

        Whitebox.setInternalState(offsetManager, "timerIsSet", new AtomicBoolean(false));
        // Trigger commit
        Whitebox.invokeMethod(offsetManager, "commitToKafkaIfNeeded");

        // Wait for async operations to complete
        TestUtils.sleep(3000);

        // Verify initial commit
        verify(consumerDelegate).commit(commitCaptor.capture());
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
        spyOffsetManager.init(kafkaConsumer);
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
}