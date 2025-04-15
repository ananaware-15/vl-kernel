/*
 * Copyright (C) 2025. TraceLink Inc.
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
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.common.KafkaException;
import org.junit.After;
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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.mpf.parallelconsumer.ParallelKafkaConsumer.CONSUMER_PARTITION_LOCK_THREAD_ID;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager.getPartitionLockKey;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertNull;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doAnswer;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.verifyPrivate;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({ParallelKafkaConsumer.class, MPFConfigRetriever.class, PropertiesUtils.class, MPFRedisClient.class,
        TLLauncher.class, LivenessManager.class, MPFKafkaConsumer.class, Instant.class, MessageUtils.class})
public class ParallelKafkaConsumerTest {

    private static final int CONSUMER_POLL_INTERVAL_MS = 2000;
    private ContextLogger contextLogger;
    private ParallelKafkaConsumer parallelKafkaConsumer;
    private ParallelKafkaConsumer spiedParallelKafkaConsumer;
    private PartitionQueueManager partitionQueueManager;
    private TLMessagePipelineManager pipelineManager;
    private MPFKafkaClient mpfKafkaClient;
    private MPFRedisClient mpfRedisClient;
    private Vertx vertx;
    private Clock clock;
    private ActionFetchAppMessageInfoMessagePipelineTypeDef config;
    private ArgumentCaptor<TLKafkaConsumerConfig> configCaptor;
    private ArgumentCaptor<Set<String>> topicsCaptor;
    private static final String TOPIC = "test-app.test-topic";
    private AtomicReference<Handler<Long>> healthCheckHandler;
    private static TestScheduler testScheduler;
    private MPFConfigRetriever mpfConfigRetriever;
    private TopicPartition tp0;
    private TopicPartition tp1;
    private TopicPartition tp2;


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ParallelKafkaConsumerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        testScheduler = new TestScheduler();
        RxJavaPlugins.setComputationSchedulerHandler(s -> testScheduler);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", ParallelKafkaConsumerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        RxJavaPlugins.reset();
        configCaptor = ArgumentCaptor.forClass(TLKafkaConsumerConfig.class);
        topicsCaptor = ArgumentCaptor.forClass(Set.class);

        clock = Clock.fixed(Instant.ofEpochMilli(0), ZoneId.systemDefault());

        healthCheckHandler = new AtomicReference<>();
        vertx = mock(Vertx.class);
        doAnswer(invocation -> {
            healthCheckHandler.compareAndSet(null, invocation.getArgument(1));
            return 1L;
        }).when(vertx).setPeriodic(anyLong(), any(Handler.class));

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(ParallelKafkaConsumerTest.class));
        mpfConfigRetriever = mock(MPFConfigRetriever.class);
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFConfigRetriever.class, "INSTANCE", mpfConfigRetriever, true));
        when(mpfConfigRetriever.getKafkaBootstrapServerAddress()).thenReturn(Single.just("localhost:9092"));
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(true);

        mpfRedisClient = mock(MPFRedisClient.class);
        when(mpfRedisClient.rxAcquireLockWithExpiry(anyString(), anyLong(), anyLong(), anyLong()))
                .thenReturn(Single.just(true));
        when(mpfRedisClient.rxReleaseLock(anyString(), anyLong()))
                .thenReturn(Completable.complete());
        mockStatic(MPFRedisClient.class);
        when(MPFRedisClient.getInstance()).thenReturn(mpfRedisClient);

        partitionQueueManager = mock(PartitionQueueManager.class);
        config = getConfig();
        pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getVertx()).thenReturn(vertx);
        TLMessagePipeline messagePipeline = mock(TLMessagePipeline.class);
        when(messagePipeline.getPipelineManager()).thenReturn(pipelineManager);
        when(messagePipeline.getMpfKafkaConfig()).thenReturn(new MPFKafkaConfig());
        mpfKafkaClient = mock(MPFKafkaClient.class);
        when(mpfKafkaClient.init(configCaptor.capture(), topicsCaptor.capture())).thenReturn(Completable.complete());
        KafkaConsumerRecords<String, String> records = getConsumerRecords(50, 10);
        when(mpfKafkaClient.poll(any(Duration.class))).thenReturn(Single.just(records));
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.complete());
        when(mpfKafkaClient.pausePartition(any(TopicPartition.class))).thenReturn(Completable.complete());
        when(mpfKafkaClient.pausePartitions(anySet())).thenReturn(Completable.complete());
        when(mpfKafkaClient.resumePartition(any(TopicPartition.class))).thenReturn(Completable.complete());
        when(mpfKafkaClient.seekOffsetsAndResume(anySet()))
                .thenAnswer(inv -> Single.just(List.copyOf(inv.getArgument(0))));
        parallelKafkaConsumer = new ParallelKafkaConsumer(config, partitionQueueManager,
                messagePipeline, mpfKafkaClient, contextLogger, vertx);
        initConsumer();
        spiedParallelKafkaConsumer = spy(parallelKafkaConsumer);

        tp0 = new TopicPartition(TOPIC, 0);
        tp1 = new TopicPartition(TOPIC, 1);
        tp2 = new TopicPartition(TOPIC, 2);
    }

    @After
    public void afterEach() {
        if (Objects.nonNull(parallelKafkaConsumer)) {
            parallelKafkaConsumer.stopPoll().test().awaitCount(1).assertNoErrors();
        }
        if (Objects.nonNull(spiedParallelKafkaConsumer)) {
            spiedParallelKafkaConsumer.stopPoll().test().awaitCount(1).assertNoErrors();
        }
    }

    @Test
    public void testInit() {
        assertFalse(parallelKafkaConsumer.isShuttingDown());
        TLKafkaConsumerConfig configMap = configCaptor.getValue();
        assertEquals("localhost:9092", configMap.get("bootstrap.servers"));
        assertEquals(false, configMap.get("enable.auto.commit"));
        assertEquals("TestPipeline", configMap.get("group.id"));
        assertEquals("SSL", configMap.get("security.protocol"));
        assertEquals(TLKafkaConsumerConfig.TLKafkaConsumerIsolationLevel.READ_COMMITTED.toString(),
                configMap.get("isolation.level"));
        assertEquals(50, configMap.get("max.poll.records"));
        assertEquals(3000000, configMap.get("max.poll.interval.ms"));
        assertEquals(45000, configMap.get("session.timeout.ms"));
        assertEquals(CooperativeStickyAssignor.class.getCanonicalName(), configMap.get("partition.assignment.strategy"));
        assertEquals("TestPipeline", configMap.get("client.id"));

        Set<String> topics = topicsCaptor.getValue();
        assertEquals(Set.of("topic1", "topic2"), topics);

        verify(mpfKafkaClient).init(configCaptor.capture(), topicsCaptor.capture());
        verify(mpfKafkaClient, never()).poll(any(Duration.class));
        assertFalse(spiedParallelKafkaConsumer.getConsumerStates().contains(ParallelKafkaConsumer.ConsumerState.SHUTTING_DOWN));

        spiedParallelKafkaConsumer.stopPoll().test().awaitCount(1).assertNoErrors();
        assertTrue(spiedParallelKafkaConsumer.getConsumerStates().contains(ParallelKafkaConsumer.ConsumerState.SHUTTING_DOWN));
        assertTrue(parallelKafkaConsumer.isShuttingDown());
    }

    @Test
    public void testStartPoll() {
        parallelKafkaConsumer.startPoll(true)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(mpfKafkaClient, atLeastOnce()).poll(any(Duration.class));
        verify(contextLogger, atLeastOnce()).debug(eq("Polled 50 records from Kafka"));
    }

    @Test
    public void testStartPollNoRedis() {
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(false);
        parallelKafkaConsumer.startPoll(true)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(mpfKafkaClient, atLeastOnce()).poll(any(Duration.class));
        verify(contextLogger, atLeastOnce()).debug(eq("Polled 50 records from Kafka"));
    }

    @Test
    public void testStartPollNoOpIfAppNotStarted() {
        parallelKafkaConsumer.startPoll(false)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(mpfKafkaClient, never()).poll(any(Duration.class));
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

        verify(mpfKafkaClient, atLeastOnce()).poll(any(Duration.class));
    }

    @Test
    public void testStartPollSubscribesToHealthCheck() {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(0, 1);
        when(mpfKafkaClient.poll(any(Duration.class))).thenReturn(Single.just(records));

        Whitebox.setInternalState(spiedParallelKafkaConsumer, "numConsecutiveHealthCheckFailures",
                new AtomicLong(1), ParallelKafkaConsumer.class);

        spiedParallelKafkaConsumer.startPoll(true)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(500);

        testScheduler.advanceTimeBy((long) config.getParallelConsumer().getConsumerPollIntervalMs() * 3, TimeUnit.MILLISECONDS);
        healthCheckHandler.get().handle(0L);

        UnitTestUtils.sleep(1000);

        assertEquals(0, ((AtomicLong) Whitebox.getInternalState(spiedParallelKafkaConsumer,
                "numConsecutiveHealthCheckFailures", ParallelKafkaConsumer.class)).get());
    }

    @Test
    public void testAssignPartitions() {
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());

        spiedParallelKafkaConsumer.partitionsAssigned(Set.of(tp0, tp1));
        verify(mpfKafkaClient).pausePartitions(eq(Set.of(tp0, tp1)));
        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp1, 1);
        verify(mpfKafkaClient).seekOffsetsAndResume(eq(Set.of(tp0, tp1)));
        verify(mpfRedisClient).rxReleaseLock(eq(getPartitionLockKey(tp0, config.getMessagePipelineName())),
                eq(CONSUMER_PARTITION_LOCK_THREAD_ID));
        verify(mpfRedisClient).rxReleaseLock(eq(getPartitionLockKey(tp1, config.getMessagePipelineName())),
                eq(CONSUMER_PARTITION_LOCK_THREAD_ID));
        // todo poll some partitions while others locked.
        // todo no redis in middle of acquiring lock
        // todo check that seek tests are sufficient.
    }

    @Test
    public void testAssignPartitionsNoRedis() {
        when(mpfConfigRetriever.useRedisOffsetManagement()).thenReturn(false);
        RxJavaPlugins.setIoSchedulerHandler(s -> Schedulers.trampoline());
        spiedParallelKafkaConsumer.partitionsAssigned(Set.of(tp0, tp1));
        verify(mpfKafkaClient, never()).pausePartitions(anySet());
        verifyAcquireLock(tp0, 0);
        verifyAcquireLock(tp1, 0);
        verify(mpfKafkaClient, never()).seekOffsetsAndResume(eq(Set.of(tp0, tp1)));
        verify(mpfRedisClient, never()).rxReleaseLock(anyString(), anyLong());
    }

    @Test
    public void testAssignPartitionsFailToPauseOrAcquireLock() {
        int redisPollIntervalMs = 20000;
        config.getParallelConsumer().setRedisPartitionLockPollingIntervalMs(redisPollIntervalMs);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        ArgumentCaptor<Handler<Long>> pollTimerCaptor = ArgumentCaptor.forClass(Handler.class);

        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        when(mpfKafkaClient.pausePartitions(anySet()))
                .thenReturn(Completable.error(new KafkaException("Failed to pause")));
        when(mpfKafkaClient.poll(any(Duration.class))).thenReturn(Single.just(emptyRecords));
        when(mpfRedisClient.rxAcquireLockWithExpiry(anyString(), anyLong(), anyLong(), anyLong()))
                .thenReturn(Single.just(false));
        spiedParallelKafkaConsumer.startPoll(true).test().awaitCount(1).assertComplete();
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verify(mpfKafkaClient).poll(any(Duration.class));
        verify(vertx).setTimer(eq(config.getParallelConsumer().getConsumerPollIntervalMs().longValue()),
                pollTimerCaptor.capture());
        Handler<Long> pollCallback = pollTimerCaptor.getValue();

        spiedParallelKafkaConsumer.partitionsAssigned(Set.of(tp0, tp1));
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verify(mpfKafkaClient).pausePartitions(eq(Set.of(tp0, tp1)));
        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp1, 1);
        verify(mpfKafkaClient, never()).seekOffsetsAndResume(eq(Set.of(tp0, tp1)));
        verify(mpfRedisClient, never()).rxReleaseLock(anyString(), anyLong());

        pollCallback.handle(1L);
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        // (2s) Kafka isn't polled while partitions aren't paused.
        verify(mpfKafkaClient).poll(any(Duration.class));
        verify(mpfKafkaClient, times(2)).pausePartitions(eq(Set.of(tp0, tp1)));
        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp1, 1);
        verify(mpfKafkaClient, never()).seekOffsetsAndResume(eq(Set.of(tp0, tp1)));
        verify(mpfRedisClient, never()).rxReleaseLock(anyString(), anyLong());

        when(mpfRedisClient.rxAcquireLockWithExpiry(eq(getPartitionLockKey(tp0, config.getMessagePipelineName())),
                anyLong(), anyLong(), anyLong()))
                .thenReturn(Single.just(true));
        testScheduler.advanceTimeBy(redisPollIntervalMs, TimeUnit.MILLISECONDS);
        // (22s) Even if partitions aren't paused will still try to acquire locks.
        verifyAcquireLock(tp0, 2);
        verifyAcquireLock(tp1, 2);
        // If successful seek and resume that partition
        verify(mpfKafkaClient).seekOffsetsAndResume(eq(Set.of(tp0)));
        verify(mpfRedisClient).rxReleaseLock(eq(getPartitionLockKey(tp0, config.getMessagePipelineName())),
                eq(CONSUMER_PARTITION_LOCK_THREAD_ID));
        verify(mpfRedisClient, never()).rxReleaseLock(eq(getPartitionLockKey(tp1, config.getMessagePipelineName())),
                eq(CONSUMER_PARTITION_LOCK_THREAD_ID));

        pollCallback.handle(1L);
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        // (23s) Even though one partition is resumed, still don't poll since other isn't paused.
        verify(mpfKafkaClient).poll(any(Duration.class));
        // Only try to pause the one partition that didn't acquire lock.
        verify(mpfKafkaClient, times(2)).pausePartitions(eq(Set.of(tp0, tp1)));
        verify(mpfKafkaClient, times(1)).pausePartitions(eq(Set.of(tp1)));

        // Assign another partition.
        spiedParallelKafkaConsumer.partitionsAssigned(Set.of(tp2));
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        // (24s) Only try to acquire lock for partitions who haven't acquired locks yet
        verify(mpfKafkaClient).pausePartitions(eq(Set.of(tp2)));
        verifyAcquireLock(tp0, 2);
        verifyAcquireLock(tp1, 3);
        verifyAcquireLock(tp2, 1);

        pollCallback.handle(1L);
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        // (25s) On next poll try to pause both unpaused partitions
        verify(mpfKafkaClient).poll(any(Duration.class));
        verify(mpfKafkaClient).pausePartitions(eq(Set.of(tp2, tp1)));
    }

    @Test
    public void testAcquireAssignLockExceedProcessingTimeout() {
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        mockStatic(Instant.class);
        when(Instant.now()).thenAnswer(inv -> clock.instant());
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        ArgumentCaptor<Handler<Long>> pollTimerCaptor = ArgumentCaptor.forClass(Handler.class);

        when(mpfKafkaClient.pausePartitions(anySet()))
                .thenReturn(Completable.error(new KafkaException("Failed to pause")));
        when(mpfKafkaClient.pausePartitions(eq(Set.of())))
                .thenReturn(Completable.complete());
        when(mpfKafkaClient.poll(any(Duration.class))).thenReturn(Single.just(emptyRecords));
        when(mpfRedisClient.rxAcquireLockWithExpiry(anyString(), anyLong(), anyLong(), anyLong()))
                .thenReturn(Single.just(false));

        spiedParallelKafkaConsumer.startPoll(true).test().awaitCount(1).assertComplete();
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verify(mpfKafkaClient).poll(any(Duration.class));
        verify(vertx).setTimer(eq(config.getParallelConsumer().getConsumerPollIntervalMs().longValue()),
                pollTimerCaptor.capture());
        Handler<Long> pollCallback = pollTimerCaptor.getValue();

        spiedParallelKafkaConsumer.partitionsAssigned(Set.of(tp0, tp1));
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verify(mpfKafkaClient).pausePartitions(eq(Set.of(tp0, tp1)));
        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp1, 1);
        verify(mpfKafkaClient, never()).seekOffsetsAndResume(eq(Set.of(tp0, tp1)));
        verify(mpfRedisClient, never()).rxReleaseLock(anyString(), anyLong());

        pollCallback.handle(1L);
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        // (2s) Kafka isn't polled while partitions aren't paused.
        verify(mpfKafkaClient).poll(any(Duration.class));
        verify(mpfKafkaClient, times(2)).pausePartitions(eq(Set.of(tp0, tp1)));
        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp1, 1);
        verify(mpfKafkaClient, never()).seekOffsetsAndResume(eq(Set.of(tp0, tp1)));
        verify(mpfRedisClient, never()).rxReleaseLock(anyString(), anyLong());

        // after exceeding processing timeout, kafka is polled even though didn't pause or acquire lock.
        clock = Clock.offset(clock, Duration.ofMinutes(config.getParallelConsumer().getMaxMessageProcessingTimeInMins()));
        clock = Clock.offset(clock, Duration.ofSeconds(1));
        pollCallback.handle(1L);
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        verify(mpfKafkaClient, times(2)).poll(any(Duration.class));
        verify(mpfKafkaClient, times(2)).pausePartitions(eq(Set.of(tp0, tp1)));
        verifyAcquireLock(tp0, 1);
        verifyAcquireLock(tp1, 1);
        verify(mpfKafkaClient, never()).seekOffsetsAndResume(eq(Set.of(tp0, tp1)));
        verify(mpfRedisClient, never()).rxReleaseLock(anyString(), anyLong());
    }

    /**
     * Verify number of times acquireLock has been called for partition.
     *
     * @param partition Partition for which lock has been acquired.
     * @param times     Number of times to verify that lock has attempted to be acquired.
     */
    private void verifyAcquireLock(TopicPartition partition, int times) {
        verify(mpfRedisClient, times(times))
                .rxAcquireLockWithExpiry(eq(getPartitionLockKey(partition, config.getMessagePipelineName())),
                        eq(0L),
                        eq(config.getParallelConsumer().getRedisPartitionLockTimeoutMs().longValue()),
                        eq(CONSUMER_PARTITION_LOCK_THREAD_ID));
    }

    @Test
    public void testHealthCheckFailureThreshold() {
        mockStatic(LivenessManager.class);
        LivenessManager livenessManager = mock(LivenessManager.class);
        LivenessStatus livenessStatus = mock(LivenessStatus.class);
        when(livenessStatus.getIsAlive()).thenReturn(true);
        when(livenessManager.getLivenessStatus()).thenReturn(livenessStatus);
        when(LivenessManager.getInstance()).thenReturn(livenessManager);
        when(mpfKafkaClient.poll(any(Duration.class))).thenReturn(Single.error(new TimeoutException()));

        spiedParallelKafkaConsumer.startPoll(true)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        long healthCheckInterval = (long) config.getParallelConsumer().getConsumerPollIntervalMs() * 3;
        for (int i = 1; i < 6; i++) {
            testScheduler.advanceTimeBy(healthCheckInterval, TimeUnit.MILLISECONDS);
            healthCheckHandler.get().handle(0L);
            UnitTestUtils.sleep(500);
            assertEquals(i, ((AtomicLong) Whitebox.getInternalState(spiedParallelKafkaConsumer,
                    "numConsecutiveHealthCheckFailures", ParallelKafkaConsumer.class)).get());
        }

        testScheduler.advanceTimeBy(healthCheckInterval, TimeUnit.MILLISECONDS);
        healthCheckHandler.get().handle(0L);
        UnitTestUtils.sleep(500);
        verify(vertx, times(11)).cancelTimer(anyLong());
        verify(mpfKafkaClient, times(5)).closeKafkaConsumer();
        verify(mpfKafkaClient, times(6)).init(any(TLKafkaConsumerConfig.class), anySet());
        verify(mpfKafkaClient, times(6)).poll(any(Duration.class));
        verify(livenessManager).setAliveStatusFalse(eq("Message consumer has failed health check " + 6 + " times in a row."));
    }

    @Test
    public void testPollError() throws Exception {
        when(mpfKafkaClient.poll(any(Duration.class))).thenReturn(Single.error(new KafkaException("Test error")));
        spiedParallelKafkaConsumer.startPoll(true)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(mpfKafkaClient, atLeastOnce()).poll(any(Duration.class));
        verifyPrivate(spiedParallelKafkaConsumer).invoke("pollWithDelay");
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

        // Pause is no-op for PC
        verify(mpfKafkaClient, never()).pausePartition(any(TopicPartition.class));
    }

    @Test
    public void testResumeConsumptionConsumerNull() {
        when(mpfKafkaClient.isConsumerNull()).thenReturn(true);
        parallelKafkaConsumer.resumeMessageConsumption()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(mpfKafkaClient, times(2)).init(any(TLKafkaConsumerConfig.class), anySet());
        verify(mpfKafkaClient, atLeastOnce()).poll(any(Duration.class));
    }

    @Test
    public void testResumeConsumptionConsumerIsPaused() {
        parallelKafkaConsumer.pauseMessageConsumption().test().awaitCount(1).assertNoErrors();
        assertTrue(parallelKafkaConsumer.getConsumerStates().contains(ParallelKafkaConsumer.ConsumerState.PAUSED));
        verify(mpfKafkaClient).init(any(TLKafkaConsumerConfig.class), anySet());

        parallelKafkaConsumer.resumeMessageConsumption()
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertFalse(parallelKafkaConsumer.getConsumerStates().contains(ParallelKafkaConsumer.ConsumerState.PAUSED));
        verify(mpfKafkaClient).init(any(TLKafkaConsumerConfig.class), anySet()); // Should not have been called again

        UnitTestUtils.sleep(100);

        verify(mpfKafkaClient, atLeastOnce()).poll(any(Duration.class));
    }

    @Test
    public void testResumeConsumptionAlreadyResumed() {
        parallelKafkaConsumer.startPoll(true)
                .andThen(Completable.defer(parallelKafkaConsumer::resumeMessageConsumption))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        UnitTestUtils.sleep(100);

        verify(mpfKafkaClient).init(any(TLKafkaConsumerConfig.class), anySet()); // Should only be once from initialization
        verify(contextLogger).debug(eq("The consumer has already resumed"));
    }

    @Test
    public void testProcessSqsMessages() throws Exception {
        whenNew(MPFController.class).withAnyArguments().thenReturn(mock(MPFController.class));
        mockStatic(MPFKafkaConsumer.class);
        MPFKafkaConsumer consumer = mock(MPFKafkaConsumer.class);
        when(consumer.processSqsMessages(anyList()))
                .thenAnswer(invocation -> Single.just(invocation.getArgument(0)));
        when(MPFKafkaConsumer.createConsumer(any(TLMessagePipeline.class), any(MPFKafkaConfig.class), any(MPFController.class), anyInt()))
                .thenReturn(consumer);
        KafkaConsumerRecord<String, String> record = mock(KafkaConsumerRecord.class);
        List<KafkaConsumerRecord<String, String>> records = List.of(record);
        parallelKafkaConsumer.processSqsMessages(records)
                .test()
                .assertValue(val -> record.equals(val.get(0)));
        verify(consumer).processSqsMessages(eq(records));
    }

    @Test
    public void testProcessSqsMessagesEmptyList() {
        mockStatic(MPFKafkaConsumer.class);
        MPFKafkaConsumer consumer = mock(MPFKafkaConsumer.class);
        when(MPFKafkaConsumer.createConsumer(any(TLMessagePipeline.class), any(MPFKafkaConfig.class), any(MPFController.class), anyInt()))
                .thenReturn(consumer);
        parallelKafkaConsumer.processSqsMessages(List.of())
                .test()
                .assertValue(List::isEmpty);
        verify(consumer, never()).processSqsMessages(anyList());
    }

    @Test
    public void testPollWithEmptyOptionalFromAddRecord() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(500);

        verify(mpfKafkaClient, times(2)).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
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
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(500);

        verify(mpfKafkaClient, times(3)).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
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
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        TopicPartition pausedPartition = new TopicPartition(TOPIC, 0);
        when(mpfKafkaClient.resumePartition(eq(pausedPartition))).thenReturn(Completable.complete());
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());
        when(partitionQueueManager.canContinueQueue(any())).thenReturn(true);

        Set<TopicPartition> pausedPartitions = new HashSet<>();
        pausedPartitions.add(pausedPartition);
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "pausedPartitions", pausedPartitions);

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(1000);

        verify(mpfKafkaClient, times(2)).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(mpfKafkaClient).resumePartition(eq(pausedPartition));
        verify(partitionQueueManager, times(5)).addRecord(any());
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("pausePartition", any());
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("resumePartitionsIfNeeded");
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("poll");
        verifyPrivate(spiedParallelKafkaConsumer, times(1)).invoke("pollWithDelay");
    }

    @Test
    public void testResumesPausedPartitionRevoked() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        TopicPartition pausedPartition = new TopicPartition(TOPIC, 0);
        when(mpfKafkaClient.resumePartition(eq(pausedPartition))).thenReturn(Completable.complete());
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());
        when(partitionQueueManager.canContinueQueue(any())).thenReturn(true);

        Set<TopicPartition> pausedPartitions = new HashSet<>();
        pausedPartitions.add(pausedPartition);
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "pausedPartitions", pausedPartitions);

        spiedParallelKafkaConsumer.partitionsRevoked(pausedPartitions);

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(1000);

        verify(mpfKafkaClient, times(2)).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(mpfKafkaClient, never()).resumePartition(eq(pausedPartition));
    }

    @Test
    public void testResumesPausedPartitionError() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        TopicPartition pausedPartition = new TopicPartition(TOPIC, 0);
        when(mpfKafkaClient.resumePartition(eq(pausedPartition)))
                .thenReturn(Completable.error(new KafkaException("Error resuming partition")));
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());
        when(partitionQueueManager.canContinueQueue(any())).thenReturn(true);

        Set<TopicPartition> pausedPartitions = new HashSet<>();
        pausedPartitions.add(pausedPartition);
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "pausedPartitions", pausedPartitions);

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(1000);

        verify(mpfKafkaClient, times(2)).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(mpfKafkaClient, times(2)).resumePartition(eq(pausedPartition));
        Map<TopicPartition, Integer> failedPartitions = Whitebox.getInternalState(spiedParallelKafkaConsumer, "partitionFailureCount", ParallelKafkaConsumer.class);
        assertEquals(Integer.valueOf(2), failedPartitions.get(pausedPartition));
    }

    @Test
    public void testResumesPausedPartitionErrorFailureThresholdMet() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        TopicPartition pausedPartition = new TopicPartition(TOPIC, 0);
        when(mpfKafkaClient.resumePartition(eq(pausedPartition)))
                .thenReturn(Completable.error(new KafkaException("Error resuming partition")))
                .thenReturn(Completable.error(new KafkaException("Error resuming partition")))
                .thenReturn(Completable.complete());
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());
        when(partitionQueueManager.canContinueQueue(any())).thenReturn(true);

        Set<TopicPartition> pausedPartitions = new HashSet<>();
        pausedPartitions.add(pausedPartition);
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "pausedPartitions", pausedPartitions);
        Map<TopicPartition, Integer> failedPartitions = new ConcurrentHashMap<>();
        failedPartitions.put(pausedPartition, 1);
        Whitebox.setInternalState(spiedParallelKafkaConsumer, "partitionFailureCount", failedPartitions);

        spiedParallelKafkaConsumer.startPoll(true).test().awaitCount(1).assertNoErrors();

        TestUtils.sleep(1000);

        verify(mpfKafkaClient, atLeastOnce()).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(mpfKafkaClient, atLeastOnce()).resumePartition(eq(pausedPartition));
        verify(mpfKafkaClient).closeKafkaConsumer();
        verifyPrivate(spiedParallelKafkaConsumer, atLeast(1)).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, atLeast(1)).invoke("recreateKafkaConsumer");
        failedPartitions = Whitebox.getInternalState(spiedParallelKafkaConsumer, "partitionFailureCount", ParallelKafkaConsumer.class);
        assertNull(failedPartitions.get(pausedPartition));
    }

    @Test
    public void testPausePartitionError() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(1, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        TopicPartition pausedPartition = new TopicPartition(TOPIC, 0);
        when(mpfKafkaClient.pausePartition(eq(pausedPartition)))
                .thenReturn(Completable.error(new KafkaException("Error pausing partition")));
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.of(pausedPartition));

        spiedParallelKafkaConsumer.startPoll(true).test().awaitCount(1).assertNoErrors();

        TestUtils.sleep(1000);

        verify(mpfKafkaClient, atLeastOnce()).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(mpfKafkaClient).pausePartition(eq(pausedPartition));
        verify(mpfKafkaClient, never()).closeKafkaConsumer();
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("recreateKafkaConsumer");
        Map<TopicPartition, Integer> failedPartitions = Whitebox.getInternalState(spiedParallelKafkaConsumer, "partitionFailureCount", ParallelKafkaConsumer.class);
        assertEquals(Integer.valueOf(1), failedPartitions.get(pausedPartition));
    }

    @Test
    public void testPausePartitionErrorFailureThresholdMet() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));
        TopicPartition pausedPartition = new TopicPartition(TOPIC, 0);
        when(mpfKafkaClient.pausePartition(eq(pausedPartition)))
                .thenReturn(Completable.error(new KafkaException("Error pausing partition")));
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.of(pausedPartition));

        spiedParallelKafkaConsumer.startPoll(true).test().awaitCount(1).assertNoErrors();

        TestUtils.sleep(1000);

        verify(mpfKafkaClient, atLeastOnce()).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(mpfKafkaClient, atLeastOnce()).pausePartition(eq(pausedPartition));
        verify(mpfKafkaClient).closeKafkaConsumer();
        verifyPrivate(spiedParallelKafkaConsumer, atLeast(1)).invoke("closeKafkaConsumer");
        verifyPrivate(spiedParallelKafkaConsumer, atLeast(1)).invoke("recreateKafkaConsumer");
        Map<TopicPartition, Integer> failedPartitions = Whitebox.getInternalState(spiedParallelKafkaConsumer, "partitionFailureCount", ParallelKafkaConsumer.class);
        assertNull(failedPartitions.get(pausedPartition));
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
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records))
                .thenReturn(Single.just(emptyRecords));

        TopicPartition fullPartition = new TopicPartition(TOPIC, 0);
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.of(fullPartition));
        when(mpfKafkaClient.pausePartition(eq(fullPartition))).thenReturn(Completable.complete());

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(1000);

        verify(mpfKafkaClient, times(2)).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(partitionQueueManager, times(5)).addRecord(any());
        verify(mpfKafkaClient).pausePartition(eq(fullPartition));
        verifyPrivate(spiedParallelKafkaConsumer, times(5)).invoke("pausePartition", eq(fullPartition));
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("resumePartitionsIfNeeded");
        verifyPrivate(spiedParallelKafkaConsumer, times(2)).invoke("poll");
        verifyPrivate(spiedParallelKafkaConsumer).invoke("pollWithDelay");
    }

    @Test
    public void testPollWithDelayCalledWhenRecordsAreEmpty() throws Exception {
        KafkaConsumerRecords<String, String> emptyRecords = getEmptyRecords();
        when(mpfKafkaClient.poll(any(Duration.class))).thenReturn(Single.just(emptyRecords));

        Whitebox.invokeMethod(spiedParallelKafkaConsumer, "poll");

        TestUtils.sleep(500);

        verify(mpfKafkaClient, times(1)).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verifyPrivate(spiedParallelKafkaConsumer, never()).invoke("pausePartition", any());
        verifyPrivate(spiedParallelKafkaConsumer).invoke("resumePartitionsIfNeeded");
        verifyPrivate(spiedParallelKafkaConsumer).invoke("pollWithDelay");
        verifyPrivate(spiedParallelKafkaConsumer, times(1)).invoke("poll");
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
        when(mpfKafkaClient.isConsumerNull()).thenReturn(true);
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

        assertTrue(parallelKafkaConsumer.getConsumerStates().contains(ParallelKafkaConsumer.ConsumerState.CLOSED));
        verify(mpfKafkaClient).closeKafkaConsumer();

        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "closeKafkaConsumer"))
                .test().assertNoErrors();
        //verify consumer only closed once
        verify(mpfKafkaClient).closeKafkaConsumer();
    }

    @Test
    public void testCloseRestartCycleKafkaConsumer() throws Exception {
        reset(mpfKafkaClient);
        when(mpfKafkaClient.init(any(TLKafkaConsumerConfig.class), anySet())).thenReturn(Completable.complete());
        KafkaConsumerRecords<String, String> records = getEmptyRecords();
        when(mpfKafkaClient.poll(any(Duration.class))).thenReturn(Single.just(records));
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.complete());
        spiedParallelKafkaConsumer.markConsumerForRestart();
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "closeAndRecreateConsumer"))
                .test().awaitCount(1).assertNoErrors();

        assertFalse(spiedParallelKafkaConsumer.getConsumerStates().contains(ParallelKafkaConsumer.ConsumerState.CLOSED));
        verify(mpfKafkaClient).closeKafkaConsumer();
        verify(mpfKafkaClient).init(any(TLKafkaConsumerConfig.class), anySet());

        assertFalse(spiedParallelKafkaConsumer.getConsumerStates().contains(ParallelKafkaConsumer.ConsumerState.NEEDS_RESTART));

        // Mark for restart again
        spiedParallelKafkaConsumer.markConsumerForRestart();

        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "closeAndRecreateConsumer"))
                .test().awaitCount(1).assertNoErrors();

        TestUtils.sleep(1000);

        verify(mpfKafkaClient, atLeast(2)).closeKafkaConsumer();
        verify(mpfKafkaClient, atLeast(2)).init(any(TLKafkaConsumerConfig.class), anySet());
    }

    @Test
    public void testCloseKafkaConsumerErrorClosing() throws Exception {
        when(mpfKafkaClient.closeKafkaConsumer()).thenReturn(Completable.error(new RuntimeException("Failed to close Kafka consumer")));
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "closeKafkaConsumer"))
                .test().assertError(RuntimeException.class);

        verify(vertx, times(2)).cancelTimer(anyLong());
        assertFalse(spiedParallelKafkaConsumer.getConsumerStates().contains(ParallelKafkaConsumer.ConsumerState.CLOSED));
        verify(mpfKafkaClient).closeKafkaConsumer();
    }

    @Test
    public void testHealthCheckFailureThresholdNotMet() throws Exception {
        ((Completable) Whitebox.invokeMethod(spiedParallelKafkaConsumer, "checkConsumerPollingHealth"))
                .test().assertNoErrors();

        UnitTestUtils.sleep(500);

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

    @Test
    public void testMarkConsumerForRestart() throws Exception {
        KafkaConsumerRecords<String, String> records = getConsumerRecords(5, 1);
        when(mpfKafkaClient.poll(any(Duration.class)))
                .thenReturn(Single.just(records));
        when(partitionQueueManager.addRecord(any())).thenReturn(Optional.empty());

        parallelKafkaConsumer.startPoll(true).test().awaitCount(1).assertNoErrors();

        TestUtils.sleep(1000);

        parallelKafkaConsumer.markConsumerForRestart();

        TestUtils.sleep(1000);

        verify(mpfKafkaClient, atLeast(2)).poll(eq(Duration.ofMillis(CONSUMER_POLL_INTERVAL_MS)));
        verify(mpfKafkaClient).closeKafkaConsumer();
        verify(mpfKafkaClient, times(2)).init(any(TLKafkaConsumerConfig.class), anySet());
    }

    private ActionFetchAppMessageInfoMessagePipelineTypeDef getConfig() {
         return new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                 .withParallelConsumer(new ParallelConsumer()
                         .withConsumerMaxPollRecords(50)
                         .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                         .withMaxMessageProcessingTimeInMins(10)
                         .withRedisPartitionLockTimeoutMs(30000)
                         .withRedisPartitionLockPollingIntervalMs(5000)
                         .withConsumerMaxPollIntervalMs(3000000))
                 .withMessagePipelineName("TestPipeline")
                 .withTopicsToPoll(List.of("topic1", "topic2"));
    }

    private KafkaConsumerRecords<String, String> getConsumerRecords(int numberOfRecords, int numberOfPartitions) {
        KafkaConsumerRecords<String, String> consumerRecords = mock(KafkaConsumerRecords.class);
        when(consumerRecords.isEmpty()).thenReturn(0 == numberOfRecords);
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