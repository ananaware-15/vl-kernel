/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.health.liveness.LivenessStatus;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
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

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.verifyPrivate;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({KafkaConsumer.class, ParallelKafkaConsumer.class, MPFConfigRetriever.class, PropertiesUtils.class,
        TLLauncher.class, LivenessManager.class})
public class ParallelKafkaConsumerTest {


    private static final int CONSUMER_POLL_INTERVAL_MS = 2000;
    private ContextLogger contextLogger;
    private ParallelKafkaConsumer parallelKafkaConsumer;
    private ParallelKafkaConsumer spiedParallelKafkaConsumer;
    private RebalanceNotifier rebalanceNotifier;
    private PartitionQueueManager partitionQueueManager;
    private TLMessagePipeline messagePipeline;
    private TLMessagePipelineManager pipelineManager;
    private Vertx vertx;
    private ActionFetchAppMessageInfoMessagePipelineTypeDef config;
    private KafkaConsumer<String, String> kafkaConsumer;
    private ArgumentCaptor<Map<String, String>> configCaptor;
    private ArgumentCaptor<Set<String>> topicsCaptor;
    private static final String TOPIC = "test-app.test-topic";


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ParallelKafkaConsumerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", ParallelKafkaConsumerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        configCaptor = ArgumentCaptor.forClass(Map.class);
        topicsCaptor = ArgumentCaptor.forClass(Set.class);
        vertx = mock(Vertx.class);
        contextLogger = UnitTestUtils.createUnitTestLogger(ParallelKafkaConsumerTest.class);
        mockStatic(MPFConfigRetriever.class);
        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.getKafkaBootstrapServerAddress()).thenReturn(Single.just("localhost:9092"));
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);
        partitionQueueManager = mock(PartitionQueueManager.class);
        rebalanceNotifier = mock(RebalanceNotifier.class);
        config = getConfig();
        pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getVertx()).thenReturn(vertx);
        messagePipeline = mock(TLMessagePipeline.class);
        when(messagePipeline.getPipelineManager()).thenReturn(pipelineManager);
        parallelKafkaConsumer = new ParallelKafkaConsumer(config, partitionQueueManager, rebalanceNotifier,
                messagePipeline, contextLogger, vertx);
        kafkaConsumer = mock(KafkaConsumer.class);
        when(kafkaConsumer.rxSubscribe(topicsCaptor.capture())).thenReturn(Completable.complete());
        KafkaConsumerRecords<String, String> records = getConsumerRecords(50, 10);
        when(kafkaConsumer.rxPoll(any(Duration.class))).thenReturn(Single.just(records));
        when(kafkaConsumer.rxClose()).thenReturn(Completable.complete());
        when(kafkaConsumer.rxPause(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxAssignment()).thenReturn(Single.just(Set.of(new TopicPartition(TOPIC, 0))));
        when(kafkaConsumer.rxSeek(any(TopicPartition.class), anyLong())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxResume(anySet())).thenReturn(Completable.complete());
        mockStatic(KafkaConsumer.class);
        when(KafkaConsumer.<String, String>create(any(Vertx.class), configCaptor.capture())).thenReturn(kafkaConsumer);
        initConsumer();
        spiedParallelKafkaConsumer = spy(parallelKafkaConsumer);
    }

    @Test
    public void testInit() {
        assertFalse(parallelKafkaConsumer.isShuttingDown());
        Map<String, String> configMap = configCaptor.getValue();
        assertEquals("localhost:9092", configMap.get("bootstrap.servers"));
        assertEquals("false", configMap.get("enable.auto.commit"));
        assertEquals("TestPipeline", configMap.get("group.id"));
        assertEquals("SSL", configMap.get("security.protocol"));
        assertEquals(TLKafkaConsumerConfig.TLKafkaConsumerIsolationLevel.READ_COMMITTED.toString(),
                configMap.get("isolation.level"));
        assertEquals("50", configMap.get("max.poll.records"));
        assertEquals("3000000", configMap.get("max.poll.interval.ms"));
        assertEquals("45000", configMap.get("session.timeout.ms"));
        assertEquals(CooperativeStickyAssignor.class.getCanonicalName(), configMap.get("partition.assignment.strategy"));
        assertEquals("TestPipeline", configMap.get("client.id"));

        Set<String> topics = topicsCaptor.getValue();
        assertEquals(Set.of("topic1", "topic2"), topics);

        verify(kafkaConsumer).partitionsAssignedHandler(any(Handler.class));
        verify(kafkaConsumer).partitionsRevokedHandler(any(Handler.class));
        verify(kafkaConsumer, never()).rxPoll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        assertFalse(((AtomicBoolean) Whitebox.getInternalState(spiedParallelKafkaConsumer, "isShuttingDown",
                ParallelKafkaConsumer.class)).get());

        spiedParallelKafkaConsumer.stopPoll().test().awaitCount(1).assertNoErrors();
        assertTrue(((AtomicBoolean) Whitebox.getInternalState(spiedParallelKafkaConsumer, "isShuttingDown",
                ParallelKafkaConsumer.class)).get());
        assertTrue(parallelKafkaConsumer.isShuttingDown());
    }

    @Test
    public void testStartPoll() {
        parallelKafkaConsumer.startPoll(true)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(kafkaConsumer, atLeastOnce()).rxPoll(any(Duration.class));
    }

    @Test
    public void testStartPollNoOpIfAppNotStarted() {
        parallelKafkaConsumer.startPoll(false)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(kafkaConsumer, never()).rxPoll(any(Duration.class));
    }

    @Test
    public void testStartPollLocal() {
        mockStatic(PropertiesUtils.class);
        when(PropertiesUtils.isLocal()).thenReturn(true);
        parallelKafkaConsumer.startPoll(false)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(kafkaConsumer, atLeastOnce()).rxPoll(any(Duration.class));
    }

    @Test
    public void testStopPoll() {
        parallelKafkaConsumer.stopPoll()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertTrue(parallelKafkaConsumer.isShuttingDown());
    }

    @Test
    public void testPauseConsumption() {
        parallelKafkaConsumer.startPoll(true)
                .andThen(Completable.defer(parallelKafkaConsumer::pauseMessageConsumption))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer).rxPause(eq(Set.of(new TopicPartition(TOPIC, 0))));
    }

    @Test
    public void testPauseConsumptionMultipleCalls() {
        parallelKafkaConsumer.startPoll(true).test().awaitCount(1).assertNoErrors();
        List<Completable> completables = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            completables.add(parallelKafkaConsumer.pauseMessageConsumption());
        }
        Completable.merge(completables)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer).rxPause(anySet());
    }

    @Test
    public void testResumeConsumptionConsumerNull() {
        Whitebox.setInternalState(parallelKafkaConsumer, "kafkaConsumer", null, ParallelKafkaConsumer.class);
        parallelKafkaConsumer.resumeMessageConsumption()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(kafkaConsumer, times(2)).rxSubscribe(anySet());
        verify(kafkaConsumer, atLeastOnce()).rxPoll(any(Duration.class));
    }

    @Test
    public void testResumeConsumptionConsumerIsPaused() {
        TopicPartition partition = new TopicPartition(TOPIC, 0);
        long offset = 100L;
        Map<TopicPartition, Long> latestOffsets = Map.of(partition, offset);
        when(rebalanceNotifier.getLatestOffsets()).thenReturn(Single.just(latestOffsets));
        when(kafkaConsumer.rxPaused()).thenReturn(Single.just(Set.of(partition)));
        parallelKafkaConsumer.pauseMessageConsumption().test().awaitCount(1).assertNoErrors();
        assertTrue(((AtomicBoolean) Whitebox.getInternalState(parallelKafkaConsumer, "isConsumerPaused", ParallelKafkaConsumer.class)).get());
        verify(kafkaConsumer).rxSubscribe(anySet());

        parallelKafkaConsumer.resumeMessageConsumption()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertFalse(((AtomicBoolean) Whitebox.getInternalState(parallelKafkaConsumer, "isConsumerPaused", ParallelKafkaConsumer.class)).get());
        verify(kafkaConsumer).rxSubscribe(anySet()); // Should not have been called again
        verify(kafkaConsumer).rxSeek(eq(partition), eq(offset));
        verify(kafkaConsumer).rxPaused();
        verify(kafkaConsumer).rxResume(eq(Set.of(partition)));

        UnitTestUtils.sleep(100);

        verify(kafkaConsumer, atLeastOnce()).rxPoll(any(Duration.class));
    }

    @Test
    public void testResumeConsumptionAlreadyResumed() {
        parallelKafkaConsumer.startPoll(true)
                .andThen(Completable.defer(parallelKafkaConsumer::resumeMessageConsumption))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(kafkaConsumer).rxSubscribe(anySet()); // Should only be once from initialization
        verify(rebalanceNotifier, never()).getLatestOffsets();
        verify(kafkaConsumer, never()).rxSeek(any(), anyLong());
    }

    @Test
    public void testResumeConsumptionSeekError() {
        Map<TopicPartition, Long> latestOffsets = Map.of(new TopicPartition(TOPIC, 0), 100L);
        when(rebalanceNotifier.getLatestOffsets()).thenReturn(Single.just(latestOffsets));
        when(kafkaConsumer.rxSeek(any(), anyLong())).thenReturn(Completable.error(new RuntimeException("Seek error")));
        when(kafkaConsumer.rxPaused()).thenReturn(Single.just(Set.of()));
        parallelKafkaConsumer.pauseMessageConsumption().test().awaitCount(1).assertNoErrors();
        parallelKafkaConsumer.resumeMessageConsumption()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(rebalanceNotifier).getLatestOffsets();
        verify(kafkaConsumer).rxSeek(any(), anyLong());
        verify(kafkaConsumer).rxPaused();
        verify(kafkaConsumer).rxResume(anySet());
    }

    @Test
    public void testProcessSqsMessages() {
        parallelKafkaConsumer.processSqsMessages(List.of())
                .test()
                .assertError(UnsupportedOperationException.class);
    }

    @Test
    public void testPartitionsAssigned() throws Exception {
        Set<TopicPartition> assignedPartitions = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            assignedPartitions.add(new TopicPartition(TOPIC, i));
        }
        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "handlePartitionsAssigned", assignedPartitions);

        verify(rebalanceNotifier).onPartitionsAssigned(eq(assignedPartitions));
    }

    @Test
    public void testPartitionsRevoked() throws Exception {
        Set<TopicPartition> revokedPartitions = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            revokedPartitions.add(new TopicPartition(TOPIC, i));
        }
        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "handlePartitionsRevoked", revokedPartitions);

        verify(rebalanceNotifier).onPartitionsRevoked(eq(revokedPartitions));
    }

    @Test
    public void testPollWithEmptyOptionalFromAddRecord() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(kafkaConsumer.rxPoll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "kafkaConsumer", kafkaConsumer);

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(500);

        verify(kafkaConsumer, times(2)).rxPoll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(partitionQueueManager, times(5)).addRecord(any());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("pausePartition", any());
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("resumePartitionsIfNeeded");
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("poll");
        verifyPrivate(spiedParallelKafkaConsumer, times(1)).invoke("pollWithDelay");
    }

    @Test
    public void testPollContinuesAfterSuccessfulProcessing() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(kafkaConsumer.rxPoll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "kafkaConsumer", kafkaConsumer);

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(500);

        verify(kafkaConsumer, times(3)).rxPoll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(partitionQueueManager, times(10)).addRecord(any());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("pausePartition", any());
        verifyPrivate(spiedParallelKafkaConsumer, times(3)).invoke("resumePartitionsIfNeeded");
        verifyPrivate(spiedParallelKafkaConsumer, times(3)).invoke("poll");
        verifyPrivate(spiedParallelKafkaConsumer, times(1)).invoke("pollWithDelay");
    }

    @Test
    public void testPollResumesPausedPartitions() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(kafkaConsumer.rxPoll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        TopicPartition pausedPartition = new TopicPartition(TOPIC, 0);
        when(kafkaConsumer.rxResume(eq(pausedPartition))).thenReturn(Completable.complete());
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());
        when(partitionQueueManager.canContinueQueue(any())).thenReturn(true);

        Whitebox.setInternalState(spiedParallelKafkaConsumer, "kafkaConsumer", kafkaConsumer);
        Set<TopicPartition> pausedPartitions = new HashSet<>();
        pausedPartitions.add(pausedPartition);
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "pausedPartitions", pausedPartitions);

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(1000);

        verify(kafkaConsumer, times(2)).rxPoll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(kafkaConsumer).rxResume(eq(pausedPartition));
        verify(partitionQueueManager, times(5)).addRecord(any());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("pausePartition", any());
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("resumePartitionsIfNeeded");
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("poll");
        verifyPrivate(spiedParallelKafkaConsumer, times(1)).invoke("pollWithDelay");
    }

    private static KafkaConsumerRecords<String, String> getEmptyRecords() {
        KafkaConsumerRecords<String, String> emptyRecords = mock(KafkaConsumerRecords.class);
        when(emptyRecords.isEmpty()).thenReturn(true);
        return emptyRecords;
    }

    @Test
    public void testPollWithFullPartitionQueue() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(kafkaConsumer.rxPoll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));

        TopicPartition fullPartition = new TopicPartition(TOPIC, 0);
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.of(fullPartition));
        when(kafkaConsumer.rxPause(eq(fullPartition))).thenReturn(Completable.complete());

        Whitebox.setInternalState(spiedParallelKafkaConsumer, "kafkaConsumer", kafkaConsumer);

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(1000);

        verify(kafkaConsumer, times(2)).rxPoll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(partitionQueueManager, times(5)).addRecord(any());
        verify(kafkaConsumer).rxPause(eq(fullPartition));
        verifyPrivate(spiedParallelKafkaConsumer, times(5)).invoke("pausePartition", eq(fullPartition));
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("resumePartitionsIfNeeded");
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("poll");
        verifyPrivate(spiedParallelKafkaConsumer).invoke("pollWithDelay");
    }

    @Test
    public void testPollWithDelayCalledWhenRecordsAreEmpty() throws Exception {
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(kafkaConsumer.rxPoll(any(Duration.class))).thenReturn(Single.just(emptyRecords));
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "kafkaConsumer", kafkaConsumer);

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(500);

        verify(kafkaConsumer, times(1)).rxPoll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("pausePartition", any());
        verifyPrivate(spiedParallelKafkaConsumer).invoke("resumePartitionsIfNeeded");
        verifyPrivate(spiedParallelKafkaConsumer).invoke("pollWithDelay");
        verifyPrivate(spiedParallelKafkaConsumer).invoke("poll");
    }

    @Test
    public void testHealthCheckShuttingDown() throws Exception {
        spiedParallelKafkaConsumer.stopPoll().test().assertNoErrors();
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "checkConsumerPollingHealth"))
                .test().assertNoErrors();
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("init");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("startPoll", anyBoolean());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("recreateKafkaConsumer");
    }

    @Test
    public void testHealthCheckPodShuttingDown() throws Exception {
        mockStatic(TLLauncher.class);
        when(TLLauncher.isShutdownInProgress()).thenReturn(true);
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "checkConsumerPollingHealth"))
                .test().assertNoErrors();
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("init");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("startPoll", anyBoolean());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("recreateKafkaConsumer");
    }

    @Test
    public void testHealthCheckLivenessFailed() throws Exception {
        mockStatic(LivenessManager.class);
        LivenessManager livenessManager = mock(LivenessManager.class);
        LivenessStatus livenessStatus = mock(LivenessStatus.class);
        when(livenessStatus.getIsAlive()).thenReturn(false);
        when(livenessManager.getLivenessStatus()).thenReturn(livenessStatus);
        when(LivenessManager.getInstance()).thenReturn(livenessManager);
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "checkConsumerPollingHealth"))
                .test().assertNoErrors();
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("init");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("startPoll", anyBoolean());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("recreateKafkaConsumer");
    }

    @Test
    public void testHealthCheckPausedForStartup() throws Exception {
        when(pipelineManager.isPausedForStartup()).thenReturn(true);
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "checkConsumerPollingHealth"))
                .test().assertNoErrors();
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("init");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("startPoll", anyBoolean());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("recreateKafkaConsumer");
    }

    @Test
    public void testHealthCheckPausedForSqs() throws Exception {
        when(pipelineManager.isPausedForSqsProcessing()).thenReturn(true);
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "checkConsumerPollingHealth"))
                .test().assertNoErrors();
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("init");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("startPoll", anyBoolean());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("recreateKafkaConsumer");
    }

    @Test
    public void testHealthCheckConsumerIsNull() throws Exception {
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "kafkaConsumer", null,
                ParallelKafkaConsumer.class);
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "checkConsumerPollingHealth"))
                .test().assertNoErrors();
        verifyPrivate(spiedParallelKafkaConsumer).invoke("init");
        verifyPrivate(spiedParallelKafkaConsumer).invoke("startPoll", anyBoolean());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("recreateKafkaConsumer");
    }

    @Test
    public void testCloseKafkaConsumer() throws Exception {
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "closeKafkaConsumer"))
                .test().assertNoErrors();

        verify(vertx).cancelTimer(anyLong());
        assertTrue(((AtomicBoolean) Whitebox.getInternalState(parallelKafkaConsumer, "isConsumerClosed")).get());
        verify(kafkaConsumer).rxClose();

        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "closeKafkaConsumer"))
                .test().assertNoErrors();
        //verify consumer only closed once
        verify(kafkaConsumer).rxClose();
    }

    @Test
    public void testCloseKafkaConsumerErrorClosing() throws Exception {
        when(kafkaConsumer.rxClose()).thenReturn(Completable.error(new RuntimeException("Failed to close Kafka consumer")));
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "closeKafkaConsumer"))
                .test().assertError(RuntimeException.class);

        verify(vertx).cancelTimer(anyLong());
        assertFalse(((AtomicBoolean) Whitebox.getInternalState(parallelKafkaConsumer, "isConsumerClosed")).get());
        verify(kafkaConsumer).rxClose();
    }

    @Test
    public void testHealthCheckFailureThresholdNotMet() throws Exception {
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "checkConsumerPollingHealth"))
                .test().assertNoErrors();
        verifyPrivate(spiedParallelKafkaConsumer).invoke("init");
        verifyPrivate(spiedParallelKafkaConsumer).invoke("startPoll", anyBoolean());
        verifyPrivate(spiedParallelKafkaConsumer).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer).invoke("recreateKafkaConsumer");
    }

    @Test
    public void testHealthCheckFailureThresholdMet() throws Exception {
        LivenessStatus livenessStatus = mock(LivenessStatus.class);
        when(livenessStatus.getIsAlive()).thenReturn(true);
        LivenessManager livenessManager = mock(LivenessManager.class);
        when(livenessManager.getLivenessStatus()).thenReturn(livenessStatus);
        mockStatic(LivenessManager.class);
        when(LivenessManager.getInstance()).thenReturn(livenessManager);
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "numConsecutiveHealthCheckFailures", new AtomicLong(5));
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "checkConsumerPollingHealth"))
                .test().assertNoErrors();
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("init");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("startPoll", anyBoolean());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("recreateKafkaConsumer");
        verify(livenessManager).setAliveStatusFalse(anyString());
    }

    private ActionFetchAppMessageInfoMessagePipelineTypeDef getConfig() {
         return new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                 .withParallelConsumer(new ParallelConsumer()
                         .withConsumerMaxPollRecords(50)
                         .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                         .withMaxMessageProcessingTimeInMins(10)
                         .withConsumerMaxPollIntervalMs(3000000))
                 .withMessagePipelineName("TestPipeline")
                 .withTopicsToPoll(List.of("topic1", "topic2"));
    }

    private KafkaConsumerRecords<String, String> getConsumerRecords(int numberOfRecords, int numberOfPartitions) {
        KafkaConsumerRecords<String, String> consumerRecords = mock(KafkaConsumerRecords.class);
        when(consumerRecords.isEmpty()).thenReturn(false);
        when(consumerRecords.size()).thenReturn(numberOfRecords);
        for (int i = 0; i < numberOfRecords; i++) {
            int partition = i % numberOfPartitions;
            KafkaConsumerRecord<String, String> record = getConsumerRecord(TOPIC, partition);
            when(consumerRecords.recordAt(eq(i))).thenReturn(record);
        }
        return consumerRecords;
    }

    private void initConsumer() {
        parallelKafkaConsumer.init()
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }
}