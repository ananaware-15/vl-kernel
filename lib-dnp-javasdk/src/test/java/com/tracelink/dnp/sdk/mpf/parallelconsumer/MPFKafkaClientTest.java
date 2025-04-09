/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertTrue;
import static junit.framework.TestCase.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({KafkaConsumer.class})
public class MPFKafkaClientTest {

    private ContextLogger contextLogger;
    private MPFKafkaClient mpfKafkaClient;
    private Vertx vertx;
    private io.vertx.kafka.client.consumer.KafkaConsumer consumerDelegate;
    private KafkaConsumer<String, String> kafkaConsumer;
    private final ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> commitCaptor = ArgumentCaptor.forClass(Map.class);
    private final TopicPartition t1p0 = new TopicPartition("t1", 0);
    private final TopicPartition t2p0 = new TopicPartition("t2", 0);
    private final TopicPartition t1p1 = new TopicPartition("t1", 1);
    private TLKafkaConsumerConfig consumerConfig;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFKafkaClientTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFKafkaClientTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        vertx = mock(Vertx.class);
        consumerConfig = mock(TLKafkaConsumerConfig.class);
        when(consumerConfig.toMap()).thenCallRealMethod();
        contextLogger = spy(UnitTestUtils.createUnitTestLogger(MPFKafkaClientTest.class));
        mpfKafkaClient = new MPFKafkaClient(contextLogger, vertx);
        mpfKafkaClient.setPartitionsAssignedHandler(partitions -> {});
        mpfKafkaClient.setPartitionsRevokedHandler(partitions -> {});
        Map<TopicPartition, Long> latestOffsets = new ConcurrentHashMap<>(Map.of(t1p0, 101L, t1p1, 201L, t2p0, 301L));
        mpfKafkaClient.setLatestOffsetsFunction(partitions -> Single.just(latestOffsets));
        kafkaConsumer = mock(KafkaConsumer.class);
        consumerDelegate = mock(io.vertx.kafka.client.consumer.KafkaConsumer.class);
        when(kafkaConsumer.getDelegate()).thenReturn(consumerDelegate);
        when(kafkaConsumer.rxSubscribe(eq(Set.of(t1p0.getTopic(), t2p0.getTopic())))).thenReturn(Completable.complete());
        when(kafkaConsumer.rxAssignment()).thenReturn(Single.just(Set.of(t1p0, t2p0, t1p1)));
        when(kafkaConsumer.rxCommitted(eq(t1p0))).thenReturn(Single.just(new OffsetAndMetadata(101, "")));
        when(kafkaConsumer.rxCommitted(eq(t1p1))).thenReturn(Single.just(new OffsetAndMetadata(201, "")));
        when(kafkaConsumer.rxCommitted(eq(t2p0))).thenReturn(Single.just(new OffsetAndMetadata(301, "")));
        when(kafkaConsumer.rxBeginningOffsets(eq(t1p0))).thenReturn(Single.just(100L));
        when(kafkaConsumer.rxBeginningOffsets(eq(t1p1))).thenReturn(Single.just(202L));
        when(kafkaConsumer.rxBeginningOffsets(eq(t2p0))).thenReturn(Single.just(250L));
        when(kafkaConsumer.rxEndOffsets(eq(t1p0))).thenReturn(Single.just(400L));
        when(kafkaConsumer.rxEndOffsets(eq(t1p1))).thenReturn(Single.just(600L));
        when(kafkaConsumer.rxEndOffsets(eq(t2p0))).thenReturn(Single.just(500L));
        when(kafkaConsumer.rxPaused()).thenReturn(Single.just(Set.of(t1p0, t2p0, t1p1)));
        when(kafkaConsumer.rxResume(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxSeek(any(TopicPartition.class), anyLong())).thenReturn(Completable.complete());
        when(consumerDelegate.commit(commitCaptor.capture())).thenReturn(Future.succeededFuture());
        mockStatic(KafkaConsumer.class);
        when(KafkaConsumer.<String, String>create(any(Vertx.class), anyMap())).thenReturn(kafkaConsumer);
    }

    @Test
    public void testInitNoPartitionsAssignedHandler() {
        mpfKafkaClient = new MPFKafkaClient(contextLogger, vertx);
        try {
            mpfKafkaClient.setPartitionsAssignedHandler(null);
            fail();
        } catch (IllegalArgumentException e) {
            assertEquals(MPFKafkaClient.PARTITIONS_ASSIGNED_HANDLER_NULL, e.getMessage());
        }
        mpfKafkaClient.init(consumerConfig, Set.of(t1p0.getTopic(), t2p0.getTopic()))
                .test()
                .assertFailureAndMessage(IllegalArgumentException.class, MPFKafkaClient.PARTITIONS_ASSIGNED_HANDLER_NULL);
    }

    @Test
    public void testInitNoPartitionsRevokedHandler() {
        mpfKafkaClient = new MPFKafkaClient(contextLogger, vertx);
        mpfKafkaClient.setPartitionsAssignedHandler(partitions -> {});
        try {
            mpfKafkaClient.setPartitionsRevokedHandler(null);
            fail();
        } catch (IllegalArgumentException e) {
            assertEquals(MPFKafkaClient.PARTITIONS_REVOKED_HANDLER_NULL, e.getMessage());
        }
        mpfKafkaClient.init(consumerConfig, Set.of(t1p0.getTopic(), t2p0.getTopic()))
                .test()
                .assertFailureAndMessage(IllegalArgumentException.class, MPFKafkaClient.PARTITIONS_REVOKED_HANDLER_NULL);
    }

    @Test
    public void testInitNoLatestOffsetSupplier() {
        mpfKafkaClient = new MPFKafkaClient(contextLogger, vertx);
        mpfKafkaClient.setPartitionsAssignedHandler(partitions -> {});
        mpfKafkaClient.setPartitionsRevokedHandler(partitions -> {});

        mpfKafkaClient.init(consumerConfig, Set.of(t1p0.getTopic(), t2p0.getTopic()))
                .test()
                .assertFailureAndMessage(IllegalArgumentException.class, MPFKafkaClient.LATEST_OFFSETS_SUPPLIER_NULL);
    }

    @Test
    public void testInitSuccess() {
        assertTrue(mpfKafkaClient.isConsumerNull());
        initClient();
        assertFalse(mpfKafkaClient.isConsumerNull());
        verify(kafkaConsumer).partitionsAssignedHandler(any());
        verify(kafkaConsumer).partitionsRevokedHandler(any());
        verify(kafkaConsumer).rxSubscribe(eq(Set.of(t1p0.getTopic(), t2p0.getTopic())));
    }

    @Test
    public void testPartitionsAssignedHandler() {
        AtomicBoolean called = new AtomicBoolean(false);
        mpfKafkaClient.setPartitionsAssignedHandler(partitions -> {
            called.set(true);
        });
        Handler<Set<TopicPartition>> handler = Whitebox.getInternalState(mpfKafkaClient, "partitionsAssignedHandler", MPFKafkaClient.class);
        handler.handle(Set.of(t1p0));
        assertTrue(called.get());
        verify(contextLogger).info(eq("Partitions assigned: {}"), eq(Set.of(t1p0)));
    }

    @Test
    public void testPartitionsRevokedHandler() {
        AtomicBoolean called = new AtomicBoolean(false);
        mpfKafkaClient.setPartitionsRevokedHandler(partitions -> {
            called.set(true);
        });
        Handler<Set<TopicPartition>> handler = Whitebox.getInternalState(mpfKafkaClient, "partitionsRevokedHandler", MPFKafkaClient.class);
        handler.handle(Set.of(t1p0));
        assertTrue(called.get());
        verify(contextLogger).info(eq("Partitions revoked: {}"), eq(Set.of(t1p0)));
    }

    @Test
    public void testLatestOffsetSupplier() {
        Function<Set<TopicPartition>, Single<Map<TopicPartition, Long>>> latestOffsetSupplier = partitions -> Single.just(Map.of(t1p0, 101L, t1p1, 201L, t2p0, 301L));
        mpfKafkaClient.setLatestOffsetsFunction(latestOffsetSupplier);
        Function<Set<TopicPartition>, Map<TopicPartition, Long>>  supplier = Whitebox.getInternalState(mpfKafkaClient, "latestOffsetsFunction", MPFKafkaClient.class);
        assertEquals(latestOffsetSupplier, supplier);
    }

    @Test
    public void testResumePauseCommitClose() {
        when(kafkaConsumer.rxResume(eq(t1p0))).thenReturn(Completable.complete());
        when(kafkaConsumer.rxPause(eq(t1p1))).thenReturn(Completable.complete());
        when(kafkaConsumer.rxPause(eq(Set.of(t1p0, t2p0)))).thenReturn(Completable.complete());
        when(kafkaConsumer.rxClose()).thenReturn(Completable.complete());
        Map<TopicPartition, OffsetAndMetadata> offsetMap = Map.of(t1p0, new OffsetAndMetadata(101, ""), t1p1,
                new OffsetAndMetadata(201, ""));
        when(consumerDelegate.commit(eq(offsetMap))).thenReturn(Future.succeededFuture());
        initClient();

        mpfKafkaClient.resumePartition(t1p0).test().assertNoErrors();
        verify(kafkaConsumer).rxResume(eq(t1p0));

        mpfKafkaClient.pausePartition(t1p1).test().assertNoErrors();
        verify(kafkaConsumer).rxPause(eq(t1p1));

        mpfKafkaClient.pausePartitions(Set.of(t1p0, t2p0)).test().assertNoErrors();
        verify(kafkaConsumer).rxPause(eq(Set.of(t1p0, t2p0)));

        mpfKafkaClient.commitOffsets(offsetMap).test().assertNoErrors();
        verify(consumerDelegate).commit(eq(offsetMap));

        mpfKafkaClient.closeKafkaConsumer().test().assertNoErrors();
        verify(kafkaConsumer).rxClose();
    }

    @Test
    public void testGetLatestOffsets() {
        initClient();
        mpfKafkaClient.seekOffsetsAndResume()
                .test()
                .assertNoErrors()
                .assertValue(true);

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer).rxCommitted(eq(t1p0));
        verify(kafkaConsumer).rxCommitted(eq(t1p1));
        verify(kafkaConsumer).rxCommitted(eq(t2p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p1));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t2p0));
        verify(kafkaConsumer).rxSeek(eq(t1p0), eq(101L));
        verify(kafkaConsumer).rxSeek(eq(t1p1), eq(202L));
        verify(kafkaConsumer).rxSeek(eq(t2p0), eq(301L));
        verify(kafkaConsumer).rxPaused();
        verify(kafkaConsumer).rxResume(eq(Set.of(t1p0, t2p0, t1p1)));
    }

    @Test
    public void testGetLatestOffsetsOnAssignment() {
        initClient();
        mpfKafkaClient.seekOffsetsAndResume(Set.of(t1p1))
                .test()
                .assertNoErrors()
                .assertValue(List.of(t1p1));

        verify(kafkaConsumer, never()).rxAssignment();
        verify(kafkaConsumer, never()).rxCommitted(eq(t1p0));
        verify(kafkaConsumer).rxCommitted(eq(t1p1));
        verify(kafkaConsumer, never()).rxCommitted(eq(t2p0));
        verify(kafkaConsumer, never()).rxBeginningOffsets(eq(t1p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p1));
        verify(kafkaConsumer, never()).rxBeginningOffsets(eq(t2p0));
        verify(kafkaConsumer, never()).rxSeek(eq(t1p0), eq(101L));
        verify(kafkaConsumer).rxSeek(eq(t1p1), eq(202L));
        verify(kafkaConsumer, never()).rxSeek(eq(t2p0), eq(301L));
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer).rxResume(eq(Set.of(t1p1)));
    }

    @Test
    public void testGetLatestOffsetsDifferentOffsetsInRedis() {
        Map<TopicPartition, Long> latestOffsets = new HashMap<>(Map.of(t1p0, 102L, t1p1, 199L, t2p0, 301L));
        mpfKafkaClient.setLatestOffsetsFunction(partitions -> Single.just(latestOffsets));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume()
                .test()
                .assertNoErrors()
                .assertValue(true);

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer).rxCommitted(eq(t1p0));
        verify(kafkaConsumer).rxCommitted(eq(t1p1));
        verify(kafkaConsumer).rxCommitted(eq(t2p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p1));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t2p0));
        verify(kafkaConsumer).rxSeek(eq(t1p0), eq(102L));
        verify(kafkaConsumer).rxSeek(eq(t1p1), eq(202L));
        verify(kafkaConsumer).rxSeek(eq(t2p0), eq(301L));
        verify(kafkaConsumer).rxPaused();
        verify(kafkaConsumer).rxResume(eq(Set.of(t1p0, t2p0, t1p1)));
    }

    @Test
    public void testGetLatestOffsetsInvalidOffsetsInRedis() {
        Map<TopicPartition, Long> latestOffsets = new HashMap<>();
        latestOffsets.putAll(Map.of(t1p0, 450L, t1p1, 201L, t2p0, 301L));
        mpfKafkaClient.setLatestOffsetsFunction(partitions -> Single.just(latestOffsets));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume()
                .test()
                .assertNoErrors()
                .assertValue(true);

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer).rxCommitted(eq(t1p0));
        verify(kafkaConsumer).rxCommitted(eq(t1p1));
        verify(kafkaConsumer).rxCommitted(eq(t2p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p1));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t2p0));
        verify(kafkaConsumer).rxEndOffsets(eq(t1p0));
        verify(kafkaConsumer).rxEndOffsets(eq(t1p1));
        verify(kafkaConsumer).rxEndOffsets(eq(t2p0));
        verify(kafkaConsumer).rxSeek(eq(t1p0), eq(400L));
        verify(kafkaConsumer).rxSeek(eq(t1p1), eq(202L));
        verify(kafkaConsumer).rxSeek(eq(t2p0), eq(301L));
        verify(kafkaConsumer).rxPaused();
        verify(kafkaConsumer).rxResume(eq(Set.of(t1p0, t2p0, t1p1)));
    }

    @Test
    public void testGetLatestOffsetsOnAssignmentDifferentOffsetsInRedis() {
        Map<TopicPartition, Long> latestOffsets = new HashMap<>(Map.of(t1p0, 102L, t1p1, 199L, t2p0, 301L));
        mpfKafkaClient.setLatestOffsetsFunction(partitions -> Single.just(latestOffsets));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume(Set.of(t1p0, t1p1, t2p0))
                .test()
                .assertNoErrors()
                .assertValue(val -> val.containsAll(List.of(t1p0, t1p1, t2p0)));

        verify(kafkaConsumer, never()).rxAssignment();
        verify(kafkaConsumer).rxCommitted(eq(t1p0));
        verify(kafkaConsumer).rxCommitted(eq(t1p1));
        verify(kafkaConsumer).rxCommitted(eq(t2p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p0));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t1p1));
        verify(kafkaConsumer).rxBeginningOffsets(eq(t2p0));
        verify(kafkaConsumer).rxSeek(eq(t1p0), eq(102L));
        verify(kafkaConsumer).rxSeek(eq(t1p1), eq(202L));
        verify(kafkaConsumer).rxSeek(eq(t2p0), eq(301L));
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer).rxResume(eq(Set.of(t1p0, t2p0, t1p1)));
    }

    @Test
    public void testGetLatestOffsetsError() {
        mpfKafkaClient.setLatestOffsetsFunction(partitions -> Single.error(new ServiceTemporaryUnavailableException("Error")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume()
                .test()
                .assertNoErrors()
                .assertValue(false);

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer, never()).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxSeek(any(TopicPartition.class), anyLong());
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer, never()).rxResume(eq(Set.of(t1p0, t2p0, t1p1)));
    }

    @Test
    public void testGetLatestOffsetsOnAssignmentError() {
        mpfKafkaClient.setLatestOffsetsFunction(partitions -> Single.error(new ServiceTemporaryUnavailableException("Error")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume(Set.of(t1p0))
                .test()
                .assertNoErrors()
                .assertValue(List.of());

        verify(kafkaConsumer, never()).rxAssignment();
        verify(kafkaConsumer, never()).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxSeek(any(TopicPartition.class), anyLong());
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer, never()).rxResume(anySet());
    }

    @Test
    public void testGetLatestOffsetsAssignmentError() {
        when(kafkaConsumer.rxAssignment()).thenReturn(Single.error(new RuntimeException("Error getting assignment")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume()
                .test()
                .assertNoErrors();

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer, never()).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxSeek(any(TopicPartition.class), anyLong());
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer, never()).rxResume(anySet());
    }

    @Test
    public void testGetLatestOffsetsCommittedError() {
        when(kafkaConsumer.rxCommitted(any(TopicPartition.class)))
                .thenReturn(Single.error(new RuntimeException("Error getting assignment")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume()
                .test()
                .assertNoErrors();

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer, times(3)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, times(3)).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxSeek(any(TopicPartition.class), anyLong());
        verify(kafkaConsumer).rxPaused();
        verify(kafkaConsumer).rxResume(anySet());
    }

    @Test
    public void testGetLatestOffsetsOnAssignmentCommittedError() {
        when(kafkaConsumer.rxCommitted(any(TopicPartition.class)))
                .thenReturn(Single.error(new RuntimeException("Error getting assignment")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume(Set.of(t1p0, t1p1))
                .test()
                .assertNoErrors()
                .assertValue(List.of());

        verify(kafkaConsumer, never()).rxAssignment();
        verify(kafkaConsumer, times(2)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, times(2)).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxSeek(any(TopicPartition.class), anyLong());
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer, never()).rxResume(anySet());
    }

    @Test
    public void testGetLatestOffsetsBeginningOffsetError() {
        when(kafkaConsumer.rxBeginningOffsets(eq(t1p0)))
                .thenReturn(Single.error(new RuntimeException("Error getting beginning offset")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume()
                .test()
                .assertNoErrors();

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer, times(3)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, times(3)).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxSeek(eq(t1p0), anyLong());
        verify(kafkaConsumer).rxSeek(eq(t1p1), eq(202L));
        verify(kafkaConsumer).rxSeek(eq(t2p0), eq(301L));
        verify(kafkaConsumer).rxPaused();
        verify(kafkaConsumer).rxResume(anySet());
    }

    @Test
    public void testGetLatestOffsetsOnAssignmentBeginningOffsetError() {
        when(kafkaConsumer.rxBeginningOffsets(eq(t1p0)))
                .thenReturn(Single.error(new RuntimeException("Error getting beginning offset")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume(Set.of(t1p0, t1p1, t2p0))
                .test()
                .assertNoErrors()
                .assertValue(val -> val.containsAll(List.of(t1p1, t2p0)))
                .assertValue(val -> val.size() == 2);

        verify(kafkaConsumer, never()).rxAssignment();
        verify(kafkaConsumer, times(3)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, times(3)).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, never()).rxSeek(eq(t1p0), anyLong());
        verify(kafkaConsumer).rxSeek(eq(t1p1), eq(202L));
        verify(kafkaConsumer).rxSeek(eq(t2p0), eq(301L));
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer).rxResume(eq(Set.of(t1p1, t2p0)));
    }

    @Test
    public void testSeekAndResumeSeekError() {
        when(kafkaConsumer.rxSeek(any(TopicPartition.class), anyLong()))
                .thenReturn(Completable.error(new RuntimeException("Error seeking to offset")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume()
                .test()
                .assertNoErrors();

        verify(kafkaConsumer).rxAssignment();
        verify(kafkaConsumer, times(3)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, times(3)).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, times(3)).rxSeek(any(TopicPartition.class), anyLong());
        verify(kafkaConsumer).rxPaused();
        verify(kafkaConsumer).rxResume(anySet());
    }

    @Test
    public void testSeekAndResumeOnAssignmentSeekError() {
        when(kafkaConsumer.rxSeek(any(TopicPartition.class), anyLong()))
                .thenReturn(Completable.error(new RuntimeException("Error seeking to offset")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume(Set.of(t1p0, t2p0))
                .test()
                .assertNoErrors()
                .assertValue(List.of());

        verify(kafkaConsumer, never()).rxAssignment();
        verify(kafkaConsumer, times(2)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, times(2)).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, times(2)).rxSeek(any(TopicPartition.class), anyLong());
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer, never()).rxResume(anySet());
    }

    @Test
    public void testSeekAndResumeOnAssignmentPartialSeekError() {
        when(kafkaConsumer.rxSeek(eq(t1p0), anyLong()))
                .thenReturn(Completable.error(new RuntimeException("Error seeking to offset")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume(Set.of(t1p0, t2p0))
                .test()
                .assertNoErrors()
                .assertValue(List.of(t2p0));

        verify(kafkaConsumer, never()).rxAssignment();
        verify(kafkaConsumer, times(2)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, times(2)).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, times(2)).rxSeek(any(TopicPartition.class), anyLong());
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer).rxResume(Set.of(t2p0));
    }

    @Test
    public void testSeekAndResumeOnAssignmentResumeError() {
        when(kafkaConsumer.rxResume(anySet()))
                .thenReturn(Completable.error(new RuntimeException("Error resuming partitions")));
        initClient();
        mpfKafkaClient.seekOffsetsAndResume(Set.of(t1p0, t1p1, t2p0))
                .test()
                .assertNoErrors()
                .assertValue(List.of());

        verify(kafkaConsumer, never()).rxAssignment();
        verify(kafkaConsumer, times(3)).rxCommitted(any(TopicPartition.class));
        verify(kafkaConsumer, times(3)).rxBeginningOffsets(any(TopicPartition.class));
        verify(kafkaConsumer, times(3)).rxSeek(any(TopicPartition.class), anyLong());
        verify(kafkaConsumer, never()).rxPaused();
        verify(kafkaConsumer).rxResume(Set.of(t1p0, t1p1, t2p0));
    }

    private void initClient() {
        mpfKafkaClient.init(consumerConfig, Set.of(t1p0.getTopic(), t2p0.getTopic()))
                .test()
                .assertNoErrors();
    }
}