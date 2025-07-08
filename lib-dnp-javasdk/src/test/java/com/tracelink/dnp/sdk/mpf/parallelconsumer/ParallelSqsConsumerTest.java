/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsMessage;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockMessagePipelineWithPCEnabled;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;

/**
 * Test class for ParallelSqsConsumer
 * <p>
 * Created by Jackson Powell on 07Jul2025
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({PropertiesUtils.class})
public class ParallelSqsConsumerTest extends MPFTestBaseHelper {

    private ParallelSqsConsumer parallelSqsConsumer;
    private SqsPartitionQueueManager sqsPartitionQueueManager;
    private TLMessagePipelineManager pipelineManager;
    private TLMessagePipeline pipeline;
    private MPFSqsClient mpfSqsClient;
    private ActionFetchAppMessageInfoMessagePipelineTypeDef config;
    private long pollIntervalMs;
    private int maxRetries;
    private static final String TOPIC = "test-app.test-topic";
    private static final TopicPartition TP0 = new TopicPartition(TOPIC, 0);
    private static final TopicPartition TP1 = new TopicPartition(TOPIC, 1);
    private static TestScheduler testScheduler;


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", ParallelSqsConsumerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", ParallelSqsConsumerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        ContextLogger contextLogger = spy(UnitTestUtils.createUnitTestLogger(ParallelSqsConsumerTest.class));
        sqsPartitionQueueManager = mock(SqsPartitionQueueManager.class);
        when(sqsPartitionQueueManager.addRecord(any())).thenReturn(Optional.empty());
        mpfSqsClient = mock(MPFSqsClient.class);
        when(mpfSqsClient.receiveMessagesInMpfSqsQueue(anyInt()))
                .thenReturn(Single.just(ReceiveMessageResponse.builder().build()));
        config = getMockMessagePipelineWithPCEnabled();
        config.getParallelConsumer().setMpfSqsConfiguration(getSqsConfig());
        pollIntervalMs = config.getParallelConsumer().getMpfSqsConfiguration().getMpfSqsPollIntervalInMs();
        maxRetries = config.getParallelConsumer().getMpfSqsConfiguration().getMpfSqsRetries();

        pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getSqsPartitionQueueManager()).thenReturn(sqsPartitionQueueManager);
        when(pipelineManager.getMpfSqsClient()).thenReturn(mpfSqsClient);
        when(pipelineManager.getContextLogger()).thenReturn(contextLogger);
        when(pipelineManager.resumePipelinesAfterSqsBackoff()).thenReturn(Completable.complete());
        when(pipelineManager.isPausedForSqsProcessing()).thenReturn(false);

        pipeline = mock(TLMessagePipeline.class);
        when(pipeline.getPipelineManager()).thenReturn(pipelineManager);
        when(pipeline.getSqsConfig()).thenReturn(getSqsConfig());
        when(pipeline.getMaxNumberSqsMessages()).thenReturn(10);
        doNothing().when(pipeline).onPartitionsSeenInSqs(any(TopicPartition.class));
        when(pipeline.canConsumeMessagesFromSqs()).thenReturn(true);

        parallelSqsConsumer = new ParallelSqsConsumer(pipelineManager);

        mockStatic(PropertiesUtils.class);
        when(PropertiesUtils.isLocal()).thenReturn(false);
    }

    @After
    public void afterEach() {
        if (Objects.nonNull(parallelSqsConsumer)) {
            parallelSqsConsumer.stop();
        }
    }

    @Test
    public void testStartPoll() {
        parallelSqsConsumer.start(pipeline);
        verify(mpfSqsClient, never()).receiveMessagesInMpfSqsQueue(anyInt());
        verify(pipelineManager, never()).resumePipelinesAfterSqsBackoff();

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager).resumePipelinesAfterSqsBackoff();

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(2)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager).resumePipelinesAfterSqsBackoff();

        testScheduler.advanceTimeBy(pollIntervalMs * 10, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(12)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager).resumePipelinesAfterSqsBackoff();
    }

    @Test
    public void testConfigChange() {
        parallelSqsConsumer.start(pipeline);
        verify(mpfSqsClient, never()).receiveMessagesInMpfSqsQueue(anyInt());
        verify(pipelineManager, never()).resumePipelinesAfterSqsBackoff();

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager).resumePipelinesAfterSqsBackoff();

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(2)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager).resumePipelinesAfterSqsBackoff();


//        when(pipeline.getConfig()).thenReturn(config)
//        parallelSqsConsumer.start();

        testScheduler.advanceTimeBy(pollIntervalMs * 10, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(12)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager).resumePipelinesAfterSqsBackoff();
    }

    @Test
    public void testStartPollLocal() {
        when(PropertiesUtils.isLocal()).thenReturn(true);
        parallelSqsConsumer.start(pipeline);
        testScheduler.advanceTimeBy(pollIntervalMs * 10, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, never()).receiveMessagesInMpfSqsQueue(anyInt());
        verify(pipelineManager, never()).resumePipelinesAfterSqsBackoff();
    }

    @Test
    public void testStartPollNotReadyToConsumerFromSqs() {
        when(pipeline.canConsumeMessagesFromSqs()).thenReturn(false);
        parallelSqsConsumer.start(pipeline);
        testScheduler.advanceTimeBy(pollIntervalMs * 10, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, never()).receiveMessagesInMpfSqsQueue(anyInt());
        verify(pipelineManager, never()).resumePipelinesAfterSqsBackoff();

        when(pipeline.canConsumeMessagesFromSqs()).thenReturn(false);
        testScheduler.advanceTimeBy(pollIntervalMs * 10, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(10)).receiveMessagesInMpfSqsQueue(anyInt());
        verify(pipelineManager, times(1)).resumePipelinesAfterSqsBackoff();
    }

    @Test
    public void testPollError() {
        when(mpfSqsClient.receiveMessagesInMpfSqsQueue(anyInt()))
                .thenReturn(Single.error(new RuntimeException("Test error")));
        parallelSqsConsumer.start(pipeline);
        testScheduler.advanceTimeBy(pollIntervalMs * 10, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(10)).receiveMessagesInMpfSqsQueue(eq(10));
        verify(pipelineManager, never()).resumePipelinesAfterSqsBackoff();

        when(mpfSqsClient.receiveMessagesInMpfSqsQueue(anyInt()))
                .thenReturn(Single.error(new RuntimeException("Test error")));
        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(11)).receiveMessagesInMpfSqsQueue(eq(10));
        verify(pipelineManager, times(1)).resumePipelinesAfterSqsBackoff();
    }

    @Test
    public void testStopPoll() {
        parallelSqsConsumer.start(pipeline);
        testScheduler.advanceTimeBy(pollIntervalMs * 10, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(10)).receiveMessagesInMpfSqsQueue(anyInt());
        verify(pipelineManager, times(1)).resumePipelinesAfterSqsBackoff();

        parallelSqsConsumer.stop();
        testScheduler.advanceTimeBy(pollIntervalMs * 10, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(10)).receiveMessagesInMpfSqsQueue(anyInt());
        verify(pipelineManager, times(1)).resumePipelinesAfterSqsBackoff();
    }

    @Test
    public void testPollWithEmptyOptionalFromAddRecord() {
        when(mpfSqsClient.receiveMessagesInMpfSqsQueue(anyInt()))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(5, 1))))
                .thenReturn(Single.just(getReceiveMessageResponse(List.of())));

        parallelSqsConsumer.start(pipeline);
        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(1)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(5)).addRecord(any());
        verify(pipeline, times(5)).onPartitionsSeenInSqs(TP0);

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(2)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();

        testScheduler.advanceTimeBy(pollIntervalMs * (maxRetries - 1), TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(maxRetries + 1)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(1)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(5)).addRecord(any());
        verify(pipeline, times(5)).onPartitionsSeenInSqs(TP0);
    }

    @Test
    public void testPollContinuesAfterSuccessfulProcessing() {
        when(mpfSqsClient.receiveMessagesInMpfSqsQueue(anyInt()))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(4, 2))))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(6, 2))))
                .thenReturn(Single.just(getReceiveMessageResponse(List.of())));

        parallelSqsConsumer.start(pipeline);
        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(1)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(4)).addRecord(any());
        verify(pipeline, times(2)).onPartitionsSeenInSqs(TP0);
        verify(pipeline, times(2)).onPartitionsSeenInSqs(TP1);

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(2)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(10)).addRecord(any());
        verify(pipeline, times(5)).onPartitionsSeenInSqs(TP0);
        verify(pipeline, times(5)).onPartitionsSeenInSqs(TP1);

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(3)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(10)).addRecord(any());

        testScheduler.advanceTimeBy(pollIntervalMs * (maxRetries - 1), TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(maxRetries + 2)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(1)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(10)).addRecord(any());
        verify(pipeline, times(5)).onPartitionsSeenInSqs(TP0);
        verify(pipeline, times(5)).onPartitionsSeenInSqs(TP1);
    }

    @Test
    public void testPollResumesPausedPartitions() {
        when(sqsPartitionQueueManager.addRecord(any()))
                .thenReturn(Optional.of(TP0))
                .thenReturn(Optional.of(TP1));
        when(sqsPartitionQueueManager.canContinueQueue(any(TopicPartition.class))).thenReturn(false);
        when(mpfSqsClient.receiveMessagesInMpfSqsQueue(anyInt()))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(2, 2))))
                .thenReturn(Single.just(getReceiveMessageResponse(List.of())));

        parallelSqsConsumer.start(pipeline);
        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(1)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(2)).addRecord(any());
        verify(pipeline, times(1)).onPartitionsSeenInSqs(TP0);
        verify(pipeline, times(1)).onPartitionsSeenInSqs(TP1);

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(1)).receiveMessagesInMpfSqsQueue(10);

        when(sqsPartitionQueueManager.canContinueQueue(TP1)).thenReturn(true);
        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(1)).receiveMessagesInMpfSqsQueue(10);

        when(sqsPartitionQueueManager.canContinueQueue(TP0)).thenReturn(true);
        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(2)).receiveMessagesInMpfSqsQueue(10);

        testScheduler.advanceTimeBy(pollIntervalMs * (maxRetries - 2), TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(maxRetries)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(maxRetries + 1)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(1)).resumePipelinesAfterSqsBackoff();

        verify(sqsPartitionQueueManager, times(2)).addRecord(any());
        verify(pipeline, times(1)).onPartitionsSeenInSqs(TP0);
        verify(pipeline, times(1)).onPartitionsSeenInSqs(TP1);
    }

    @Test
    public void testPollImmediatelyWhenRecordsAreFull() {
        when(mpfSqsClient.receiveMessagesInMpfSqsQueue(anyInt()))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(10, 1))))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(10, 1))))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(5, 1))))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(5, 1))))
                .thenReturn(Single.just(getReceiveMessageResponse(List.of())))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(5, 1))))
                .thenReturn(Single.just(getReceiveMessageResponse(getConsumerRecords(10, 1))))
                .thenReturn(Single.just(getReceiveMessageResponse(List.of())));

        parallelSqsConsumer.start(pipeline);
        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(3)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(25)).addRecord(any());
        verify(pipeline, times(25)).onPartitionsSeenInSqs(TP0);

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(4)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(30)).addRecord(any());
        verify(pipeline, times(30)).onPartitionsSeenInSqs(TP0);

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(5)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(30)).addRecord(any());
        verify(pipeline, times(30)).onPartitionsSeenInSqs(TP0);

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(6)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(35)).addRecord(any());
        verify(pipeline, times(35)).onPartitionsSeenInSqs(TP0);

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(8)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(45)).addRecord(any());
        verify(pipeline, times(45)).onPartitionsSeenInSqs(TP0);

        testScheduler.advanceTimeBy(pollIntervalMs * (maxRetries - 2), TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(7 + maxRetries)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(0)).resumePipelinesAfterSqsBackoff();

        testScheduler.advanceTimeBy(pollIntervalMs, TimeUnit.MILLISECONDS);
        verify(mpfSqsClient, times(8 + maxRetries)).receiveMessagesInMpfSqsQueue(10);
        verify(pipelineManager, times(1)).resumePipelinesAfterSqsBackoff();
        verify(sqsPartitionQueueManager, times(45)).addRecord(any());
        verify(pipeline, times(45)).onPartitionsSeenInSqs(TP0);
    }

    private List<KafkaConsumerRecord<String, String>> getConsumerRecords(int numberOfRecords, int numberOfPartitions) {
        List<KafkaConsumerRecord<String, String>> records = new ArrayList<>();
        for (int i = 0; i < numberOfRecords; i++) {
            int partition = i % numberOfPartitions;
            records.add(getConsumerRecord(TOPIC, partition));
        }
        return records;
    }

    private ReceiveMessageResponse getReceiveMessageResponse(List<KafkaConsumerRecord<String, String>> records) {
        List<Message> messages = records.stream().map(record -> {
            MPFSqsMessage mpfSqsMessage = new MPFSqsMessage(record);
            Map<MessageSystemAttributeName, String> attributes = new HashMap<>();
            attributes.put(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT, "5");

            return Message.builder().body(Json.encode(mpfSqsMessage).get())
                    .receiptHandle("receiptHandle" + uuid()).messageId("messageId" + uuid()).attributes(attributes).build();
        }).collect(Collectors.toList());
        return ReceiveMessageResponse.builder().messages(messages).build();
    }

    private MpfSqsConfigurationTypeDefinition getSqsConfig() {
        return new MpfSqsConfigurationTypeDefinition()
                .withMpfSqsInitialDelayInSeconds(10)
                .withMpfSqsRetries(6)
                .withMpfSqsResumeAfterEmptyPolls(5)
                .withMpfSqsPollIntervalInMs(5000L);
    }
}