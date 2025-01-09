/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SimpleWorkQueueManager;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertFalse;
import static junit.framework.TestCase.assertNotNull;
import static junit.framework.TestCase.assertTrue;
import static junit.framework.TestCase.fail;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class ProcessingManagerTest {

    public static final String TEST_TOPIC = "test-app.testTopic";
    private ContextLogger contextLogger;
    private ProcessingManager processingManager;
    private ProcessingManager spiedProcessingManager;
    private MPFController controller;
    private OffsetManager offsetManager;
    private BaseWorkQueueManager workQueueManager;
    private WorkClassification simpleWorkClassification;
    private int defaultNumOfProcessors = 20;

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
    public void beforeEach() {
        contextLogger = UnitTestUtils.createUnitTestLogger(ProcessingManagerTest.class);
        controller = mock(MPFController.class);
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class))).thenReturn(Completable.complete());
        offsetManager = mock(OffsetManager.class);
        workQueueManager = mock(BaseWorkQueueManager.class);
        processingManager = new ProcessingManager(controller, workQueueManager, offsetManager, 500, contextLogger);
        spiedProcessingManager = spy(processingManager);
        simpleWorkClassification = new WorkClassification(SimpleWorkQueueManager.SIMPLE_CLASS_NAME,
                defaultNumOfProcessors);
    }

    @Test
    public void testCreateProcessors() {
        processingManager.startProcessing(List.of(simpleWorkClassification));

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
    }

    @Test
    public void testCreateProcessorWithEmptyOptional() throws Exception{
        when(workQueueManager.takeRecord(simpleWorkClassification)).thenReturn(Optional.empty());

        Flowable<KafkaConsumerRecord<String, String>> processor = Whitebox.invokeMethod(processingManager, "createProcessor",
                simpleWorkClassification, 0);

        processor
                .test()
                .awaitDone(200, TimeUnit.MILLISECONDS)
                .assertNoValues()
                .assertNoErrors()
                .assertNotComplete();

        verify(workQueueManager, atLeast(1)).takeRecord(simpleWorkClassification);
        verify(controller, never()).processConsumerRecord(any(KafkaConsumerRecord.class));
    }

    @Test
    public void testShutdown() {
        processingManager.startProcessing(List.of(simpleWorkClassification));

        // Execute
        processingManager.shutdown();

        // Verify
        assertTrue(((AtomicBoolean) Whitebox.getInternalState(processingManager, "isShuttingDown")).get());
        assertTrue(((Map<?, ?>) Whitebox.getInternalState(processingManager, "processors")).isEmpty());
    }

    @Test
    public void testShutdownBehavior() throws Exception {
        // Set up
        WorkClassification testClassification = new WorkClassification("testClassification", 1);
        processingManager.startProcessing(List.of(testClassification));

        // Set isShuttingDown to true
        Whitebox.setInternalState(processingManager, "isShuttingDown", new AtomicBoolean(true));

        // Create a processor
        Flowable<KafkaConsumerRecord<String, String>> processor = Whitebox.invokeMethod(processingManager, "createProcessor", testClassification, 0);

        // Test the processor
        processor
                .test()
//                .awaitDone(500, TimeUnit.MILLISECONDS)
                .awaitCount(1)
                .assertComplete()
                .assertNoValues()
                .assertNoErrors();

        verify(workQueueManager).takeRecord(any());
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
        when(workQueueManager.takeRecord(any(WorkClassification.class))).thenAnswer(invocation -> {
            assertTrue(20 >= ((Set) Whitebox.getInternalState(processingManager, "activePartitions", ProcessingManager.class)).size());
            if (count.getAndIncrement() < numOfMessages) {
                return Optional.of(getConsumerRecord(TEST_TOPIC, count.get() % defaultNumOfProcessors));
            } else {
                return Optional.empty();
            }
        });
        processingManager.startProcessing(List.of(simpleWorkClassification));

        int iterations = 0;
        while (!((Set) Whitebox.getInternalState(processingManager, "activePartitions", ProcessingManager.class)).isEmpty()) {
            iterations++;
            TestUtils.sleep(20);
            if (iterations > 300) fail("Too many iterations");
        }

        verify(controller, times(numOfMessages)).processConsumerRecord(any(KafkaConsumerRecord.class));
        verify(offsetManager, times(numOfMessages)).onCompletedProcessing(any(KafkaConsumerRecord.class));
        verify(workQueueManager, times(numOfMessages)).onCompletedProcessing(any(KafkaConsumerRecord.class));
    }
}