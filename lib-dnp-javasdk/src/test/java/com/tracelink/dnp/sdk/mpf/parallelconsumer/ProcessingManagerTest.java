/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.exceptions.MPFWaitCycleException;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SimpleWorkQueueManager;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentMatchers;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_S3_THROTTLING_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PROCESSOR_IDLE_TIMER;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertNotNull;
import static junit.framework.TestCase.assertNull;
import static junit.framework.TestCase.assertTrue;
import static junit.framework.TestCase.fail;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.doCallRealMethod;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({AtomicReference.class})
public class ProcessingManagerTest {

    public static final String TEST_TOPIC = "test-app.testTopic";
    private ContextLogger contextLogger;
    private ProcessingManager processingManager;
    private MPFController controller;
    private OffsetManager offsetManager;
    private BaseWorkQueueManager workQueueManager;
    private WorkClassification simpleWorkClassification;
    private DefaultMetricRegistry metricRegistry;
    private Counter s3ThrottlingCounter;
    private Timer processorIdleTimer;
    private final int defaultNumOfProcessors = 20;
    private final String consumerGroupName = "dummyConsumerGroup";
    private AtomicReference<Timer.Sample> atomicReference;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ProcessingManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", ProcessingManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        contextLogger = UnitTestUtils.createUnitTestLogger(ProcessingManagerTest.class);
        controller = mock(MPFController.class);
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class))).thenReturn(Completable.complete());
        s3ThrottlingCounter = mock(Counter.class);
        processorIdleTimer = mock(Timer.class);

        atomicReference = PowerMockito.mock(AtomicReference.class);
        whenNew(AtomicReference.class).withNoArguments().thenReturn(atomicReference);
        doCallRealMethod().when(atomicReference).get();
        doCallRealMethod().when(atomicReference).getAndSet(any());
        doCallRealMethod().when(atomicReference).set(any());

        metricRegistry = mock(DefaultMetricRegistry.class);
        doReturn(processorIdleTimer).when(metricRegistry)
                .timer(any(Class.class), eq(PC_PROCESSOR_IDLE_TIMER), anyList());
        doReturn(s3ThrottlingCounter).when(metricRegistry)
                .counter(any(Class.class), eq(MESSAGE_S3_THROTTLING_ERROR_COUNTER), ArgumentMatchers.<Pair<String, String>>any());
        offsetManager = mock(OffsetManager.class);
        workQueueManager = mock(BaseWorkQueueManager.class);
        processingManager = new ProcessingManager(controller, workQueueManager, offsetManager, 500, contextLogger,
                records -> Completable.complete(), metricRegistry, consumerGroupName);
        simpleWorkClassification = new WorkClassification(SimpleWorkQueueManager.SIMPLE_CLASS_NAME,
                defaultNumOfProcessors);
    }

    @Test
    public void testCreateProcessors() {
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(500);

        Map<WorkClassification, List<Flowable<KafkaConsumerRecord<String, String>>>> processorMap = Whitebox
                .getInternalState(processingManager, "processors", ProcessingManager.class);
        assertNotNull(processorMap);
        assertEquals(1, processorMap.size());
        List<Flowable<KafkaConsumerRecord<String, String>>> simpleProcessors =
                processorMap.get(simpleWorkClassification);
        assertEquals(defaultNumOfProcessors, simpleProcessors.size());

        for (Flowable<KafkaConsumerRecord<String, String>> processor : simpleProcessors) {
            assertNotNull(processor);
        }

        // Ensure processors only created once
        String testClassification = "TestClass";
        processingManager.startProcessing(Set.of(new WorkClassification(testClassification, 20)));
        processorMap = Whitebox
                .getInternalState(processingManager, "processors", ProcessingManager.class);
        assertEquals(1, processorMap.size());
        assertNull(processorMap.get(testClassification));
    }

    @Test
    public void testCreateProcessorWithEmptyOptional() {
        when(workQueueManager.takeRecord(simpleWorkClassification)).thenReturn(Optional.empty());

        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(100);

        verify(workQueueManager, atLeast(1)).takeRecord(simpleWorkClassification);
        verify(controller, never()).processConsumerRecord(any(KafkaConsumerRecord.class));
    }

    @Test
    public void testShutdown() {
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        // Execute
        processingManager.shutdown();

        // Verify
        assertTrue(((AtomicBoolean) Whitebox.getInternalState(processingManager, "isShuttingDown")).get());
        assertTrue(((Map<?, ?>) Whitebox.getInternalState(processingManager, "processors")).isEmpty());
    }

    @Test
    public void testActivePartitionsManagement() throws Exception {
        // Mock KafkaConsumerRecord
        KafkaConsumerRecord<String, String> mockRecord = mock(KafkaConsumerRecord.class);
        when(mockRecord.topic()).thenReturn(TEST_TOPIC);
        when(mockRecord.partition()).thenReturn(0);

        // Invoke processRecord method
        Completable result = Whitebox.invokeMethod(processingManager, "processRecord", mockRecord);

        // Verify that the TopicPartition was added to activePartitions
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions");
        assertTrue(activePartitions.contains(new TopicPartition(TEST_TOPIC, 0)));

        result.doOnComplete(() -> {
            assertFalse(activePartitions.contains(new TopicPartition(TEST_TOPIC, 0)));
            verify(offsetManager).onCompletedProcessing(mockRecord);
            verify(workQueueManager).onCompletedProcessing(mockRecord);
        }).test().awaitCount(1).assertNoErrors();
    }

    @Test
    public void testProcessing() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class)))
                .thenReturn(Completable.complete().delay(100, TimeUnit.MILLISECONDS));
        AtomicInteger count = new AtomicInteger(0);
        int numOfMessages = 500;
        when(workQueueManager.takeRecord(any(WorkClassification.class))).thenReturn(Optional.empty()).thenAnswer(invocation -> {
            assertTrue(20 >= ((Set<?>) Whitebox.getInternalState(processingManager, "activePartitions", ProcessingManager.class)).size());
            if (count.getAndIncrement() < numOfMessages) {
                return Optional.of(getConsumerRecord(TEST_TOPIC, count.get() % defaultNumOfProcessors));
            } else {
                return Optional.empty();
            }
        });
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        int iterations = 0;
        while (count.get() < numOfMessages) {
            iterations++;
            TestUtils.sleep(20);
            if (iterations > 300) fail("Too many iterations");
        }

        TestUtils.sleep(1000);

        verify(controller, times(numOfMessages)).processConsumerRecord(any(KafkaConsumerRecord.class));
        verify(offsetManager, times(numOfMessages)).onCompletedProcessing(any(KafkaConsumerRecord.class));
        verify(workQueueManager, times(numOfMessages)).onCompletedProcessing(any(KafkaConsumerRecord.class));
        verify(processorIdleTimer, atLeastOnce()).record(anyLong(), any(TimeUnit.class));
    }

    @Test
    public void testProcessingError() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class)))
                .thenReturn(Completable.error(S3Exception.builder().build()));
        when(workQueueManager.takeRecord(any(WorkClassification.class)))
                .thenReturn(Optional.of(getConsumerRecord(TEST_TOPIC, 0)));
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.handleSqsRateLimitError(anyList())).thenReturn(Completable.complete());
        processingManager = new ProcessingManager(controller, workQueueManager, offsetManager, 500, contextLogger,
                pipelineManager::handleSqsRateLimitError, metricRegistry, consumerGroupName);
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(1500);
        verify(pipelineManager, atLeastOnce()).handleSqsRateLimitError(anyList());
        verify(processorIdleTimer, never()).record(anyLong(), any(TimeUnit.class));
    }

    @Test
    public void testProcessingErrorBackoffFunctionError() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class)))
                .thenReturn(Completable.error(S3Exception.builder().build()));
        KafkaConsumerRecord<String, String> record = getConsumerRecord(TEST_TOPIC, 0);
        when(workQueueManager.takeRecord(any(WorkClassification.class)))
                .thenReturn(Optional.of(record))
                .thenReturn(Optional.empty());
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.handleSqsRateLimitError(anyList())).thenReturn(Completable.error(SqsException.builder().build()));
        processingManager = new ProcessingManager(controller, workQueueManager, offsetManager, 500, contextLogger,
                pipelineManager::handleSqsRateLimitError, metricRegistry, consumerGroupName);
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(2000);
        Set<TopicPartition> activePartitions = Whitebox.getInternalState(processingManager, "activePartitions", ProcessingManager.class);
        assertFalse(activePartitions.contains(new TopicPartition(TEST_TOPIC, 0)));
        verify(pipelineManager).handleSqsRateLimitError(anyList());
        verify(offsetManager).onCompletedProcessing(eq(record));
        verify(workQueueManager).onCompletedProcessing(eq(record));
    }

    @Test
    public void testProcessingWaitCycleError() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class)))
                .thenReturn(Completable.error(new MPFWaitCycleException("Not enough memory")));
        KafkaConsumerRecord<String, String> record = getConsumerRecord(TEST_TOPIC, 0);
        when(workQueueManager.takeRecord(any(WorkClassification.class)))
                .thenReturn(Optional.of(record))
                .thenReturn(Optional.empty());
        AtomicBoolean invoked = new AtomicBoolean(false);
        processingManager = new ProcessingManager(controller, workQueueManager, offsetManager, 500, contextLogger,
                records -> Completable.fromAction(() -> invoked.set(true)), metricRegistry, consumerGroupName);
        processingManager.startProcessing(Set.of(simpleWorkClassification));

        TestUtils.sleep(1000);
        assertFalse(invoked.get());
        verify(workQueueManager).onThrottledProcessing(eq(record));
        verify(workQueueManager, never()).onCompletedProcessing(eq(record));
        verify(offsetManager, never()).onCompletedProcessing(eq(record));
    }
}