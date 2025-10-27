/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.redis.exception.RedisTimeoutException;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev3.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.controller.MPFControllerTest;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.utils.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Scheduler;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.MESSAGE_ID_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockV2Message;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockS3ThrottlingException;
import static java.lang.Boolean.TRUE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PrepareForTest({MessageUtils.class, MPFConfigRetriever.class})
@PowerMockIgnore({"javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class OffsetTrackerTest {

    private static ContextLogger contextLogger;
    private TLMessagePipelineManager pipelineManager;
    private TLMessagePipeline messagePipeline;
    private MPFKafkaConsumer kafkaConsumer;
    private OffsetTracker offsetTracker;
    private MPFSqsClient mpfSqsClient;
    private TLMessageProcessor processor1;
    private TLMessageProcessor processor2;
    private TLMessageProcessor processor3;
    private MPFPayloadBase payloadBase;
    private MessageAdapter adapter;
    private ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> deleteCaptor;
    private ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> commitCaptor;
    private static TestScheduler testComputationScheduler;
    private static final int TIME_TO_SLEEP_MS = 2400;
    private ExecutorService ioExec;

    @Before
    public void beforeEach() throws Exception {
        RxJavaPlugins.reset();
        testComputationScheduler = new TestScheduler();
        RxJavaPlugins.setComputationSchedulerHandler(s -> testComputationScheduler);

        ioExec = Executors.newSingleThreadExecutor();
        Scheduler ioScheduler = Schedulers.from(ioExec);
        RxJavaPlugins.setIoSchedulerHandler(s -> ioScheduler);

        String s3config = ResourceUtils.loadResource("/unittest-s3-config.json");
        JsonObject moduleContextConfig = new JsonObject();
        moduleContextConfig.put("aws", s3config);
        ModuleContext moduleContext = ModuleContext.builder(moduleContextConfig).build();
        //create ContextLogger
        contextLogger = spy(UnitTestUtils.createUnitTestLogger(OffsetTrackerTest.class));

        TestUtils.setupMicrometerMetrics();

        MPFContextReqsCarrier contextReqs = mock(MPFContextReqsCarrier.class);
        mockStatic(MessageUtils.class);
        when(MessageUtils.getPayloadSchemaNameForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType().getPayloadSchemaName()));

        kafkaConsumer = mock(MPFKafkaConsumer.class);

        commitCaptor = ArgumentCaptor.forClass(List.class);
        when(kafkaConsumer.consumerCommit(commitCaptor.capture())).thenReturn(Completable.complete());
        when(kafkaConsumer.isMessageConsumptionPaused()).thenReturn(Single.just(true)).thenReturn(Single.just(false));
        doNothing().when(kafkaConsumer).incrementS3ThrottlingExceptionCounter();
        when(kafkaConsumer.pauseMessageConsumption()).thenReturn(Completable.complete());
        when(kafkaConsumer.setOffsetAndResumeConsumer()).thenReturn(Completable.complete());
        messagePipeline = mock(TLMessagePipeline.class);
        when(messagePipeline.getConfig()).thenReturn(MPFBaseUtil.getMockMessagePipeline()
                .withBatchMaxSize(3).withBatchIntervalMillisec(1000));

        deleteCaptor = ArgumentCaptor.forClass(List.class);
        mpfSqsClient = mock(MPFSqsClient.class);
        when(mpfSqsClient.deleteSqsMessages(deleteCaptor.capture())).thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(anyList())).thenReturn(Completable.complete());

        pipelineManager = mock(TLMessagePipelineManager.class);
        when(messagePipeline.getPipelineManager()).thenReturn(pipelineManager);
        when(messagePipeline.getPipelineManager().getContextReqs()).thenReturn(contextReqs);
        when(messagePipeline.getPipelineManager().getModuleContext()).thenReturn(moduleContext);
        when(pipelineManager.getMpfSqsClient()).thenReturn(mpfSqsClient);
        when(pipelineManager.handleSqsRateLimitError(anyList())).thenReturn(Completable.complete());

        offsetTracker = new OffsetTracker(kafkaConsumer, contextLogger, messagePipeline);
        verify(messagePipeline, atLeastOnce()).getPipelineManager();
        verify(messagePipeline, atLeastOnce()).getConfig();

        adapter = mock(MessageAdapter.class);
        when((adapter.setMessageStateInRedis())).thenReturn(Completable.complete());
        MPFMessageStateHolder mpfMessageStateHolder = new MPFMessageStateHolder();
        mpfMessageStateHolder.setMessageState(MPFMessageState.AWAITING_RESPONSE);
        when((adapter.getMessageStateToUpdate())).thenReturn(mpfMessageStateHolder);
        when((adapter.getMessage())).thenReturn(new Message().withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ACTIVITY_REQUEST));
        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        mockStatic(MPFConfigRetriever.class);
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);
        when(mpfConfigRetriever.useMessageStateInRedis()).thenReturn(true);

        TLContext context = mock(DnpContextRx.class);
        processor1 = mock(DnpBaseMessageProcessorV2.class);
        processor2 = mock(DnpBaseMessageProcessorV2.class);
        processor3 = mock(DnpBaseMessageProcessorV2.class);
        when(((DnpBaseMessageProcessorV2<?>)processor1).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(((DnpBaseMessageProcessorV2<?>)processor2).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(((DnpBaseMessageProcessorV2<?>)processor3).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(processor1.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        when(processor1.getName()).thenReturn("Processor:1");

        when(processor2.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        when(processor2.getName()).thenReturn("Processor:2");

        when(processor3.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        when(processor3.getName()).thenReturn("Processor:3");

        payloadBase = mock(MPFPayloadBase.class);
    }

    @After
    public void afterEach() throws InterruptedException {
        // Flush any remaining time-based batches to execute
        offsetTracker.disableTimeBasedBatching();
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        RxJavaPlugins.reset();
        if (ioExec != null) {
            ioExec.shutdownNow();
            if (!ioExec.awaitTermination(10, TimeUnit.SECONDS)) {
                System.err.println("Executor did not terminate within 10 seconds");
            }
        }
        Mockito.framework().clearInlineMocks();
    }

    @Test
    public void postMessageProcessNullTracker() {
        offsetTracker.postMessageProcessing(MPFControllerTest.getMockMessageHolderV2().getConsumerRecord(), true)
                .observeOn(Schedulers.io())
                .andThen(Completable.defer(() ->
                        offsetTracker.postMessageProcessing(MPFControllerTest.getMockMessageHolderV2().getConsumerRecord())))
                .test()
                .awaitCount(1)
                .assertResult();
    }

    @Test
    public void consumerCommitEmptyTracker() throws InterruptedException {
        when(kafkaConsumer.isOuterBatchPollComplete())
                .thenReturn(false)
                .thenReturn(false)
                .thenReturn(true);

        offsetTracker.executePreCommitHookAndCommitRecords(Guid.type1(), true)
                .test()
                .awaitCount(1)
                .assertResult();
        verify(kafkaConsumer, never()).consumerCommit(anyList());
        offsetTracker.executePreCommitHookAndCommitRecords(Guid.type1(), false)
                .test()
                .awaitCount(1)
                .assertResult();
        verify(kafkaConsumer, never()).consumerCommit(anyList());

        offsetTracker.executePreCommitHookAndCommitRecords(Guid.type1(), true)
                .test()
                .awaitCount(1)
                .assertResult();
        verify(kafkaConsumer, times(1)).consumerCommit(anyList());
        offsetTracker.executePreCommitHookAndCommitRecords(Guid.type1(), false)
                .test()
                .awaitCount(1)
                .assertResult();
        verify(kafkaConsumer, times(2)).consumerCommit(anyList());

        var handlerMap = Map.of(processor1, payloadBase, processor2, payloadBase);
        var recordTriple0 = getMockKafkaConsumerRecordsV2(0,1).get(0);
        var subscriber = offsetTracker.appendRecord(recordTriple0.getLeft())
                .flatMapCompletable(record -> executeBatch(recordTriple0.getLeft(), handlerMap,
                        Pair.of(recordTriple0.getMiddle(), recordTriple0.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        when(processor1.preCommitHook(any(DnpContextRx.class), anyList())).thenReturn(Completable.complete()
                .delay(TIME_TO_SLEEP_MS * 3, TimeUnit.MILLISECONDS, Schedulers.computation()));
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);

        offsetTracker.executePreCommitHookAndCommitRecords(Guid.type1(), false)
                .test()
                .awaitCount(1)
                .assertResult();
        verify(kafkaConsumer, times(2)).consumerCommit(anyList());
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS * 4, TimeUnit.MILLISECONDS);
        // Allow time for time-based commit to execute
        Thread.sleep(TIME_TO_SLEEP_MS);
        verify(kafkaConsumer, atLeast(3)).consumerCommit(anyList());
    }

    @Test
    public void singleMessageProcess() {
        var handlerMap = Map.of(processor1, payloadBase, processor2, payloadBase);

        var recordTriple0 = getMockKafkaConsumerRecordsV2(0,1).get(0);
        var subscriber = offsetTracker.appendRecord(recordTriple0.getLeft())
                .flatMapCompletable(record -> executeBatch(recordTriple0.getLeft(), handlerMap,
                        Pair.of(recordTriple0.getMiddle(), recordTriple0.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple0.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());
        assertFalse(offsetTracker.hasPollFinishedProcessing());

        var recordTriple1 = getMockKafkaConsumerRecordsV2(1,1).get(0);
        subscriber = offsetTracker.appendRecord(recordTriple1.getLeft())
                .flatMapCompletable(record -> executeBatch(recordTriple1.getLeft(), handlerMap,
                        Pair.of(recordTriple1.getMiddle(), recordTriple1.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple1.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        var recordTriples = getMockKafkaConsumerRecordsV2(2,2);
        var recordTriple2 = recordTriples.get(0);
        var recordTriple3 = recordTriples.get(1);
        subscriber = offsetTracker.appendRecord(recordTriple2.getLeft())
                .flatMap(record -> offsetTracker.appendRecord(recordTriple3.getLeft()))
                .flatMapCompletable(rec -> executeBatch(recordTriple3.getLeft(), handlerMap, Pair.of(recordTriple3.getMiddle(), recordTriple3.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        // commit pointer still at recordTriple1 since recordTriple2 is yet processed
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple1.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        // commit pointer will be moved to recordTriple3 when recordTriple2 is processed since recordTriple3 has been processed before
        subscriber = executeBatch(recordTriple2.getLeft(), handlerMap, Pair.of(recordTriple2.getMiddle(), recordTriple2.getRight()))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple3.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());
        assertFalse(offsetTracker.hasPollFinishedProcessing());

        verify(processor1, times(1)).preCommitHook(any(), anyList());
        verify(processor2, times(1)).preCommitHook(any(), anyList());

        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertEquals(0, offsetTracker.getBatchSizeCounter());
        assertTrue(offsetTracker.hasPollFinishedProcessing());
        verify(processor1, times(2)).preCommitHook(any(), anyList());
        verify(processor2, times(2)).preCommitHook(any(), anyList());

    }

    @Test
    public void singleMessageFallbackProcess() {
        var handlerMap = Map.of(processor1, payloadBase, processor2, payloadBase);

        // Fallback that was added to tracker
        var recordTriple0 = getMockKafkaConsumerRecordsV2(0,1).get(0);
        var subscriber = offsetTracker.appendRecord(recordTriple0.getLeft())
                .flatMap(record -> offsetTracker.setHandlers(record, Map.of()))
                .flatMapCompletable(procAndPayload ->
                        offsetTracker.postMessageProcessing(recordTriple0.getLeft(), true))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple0.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());

        // Fallback that was never added to tracker
        var recordTriple1 = getMockKafkaConsumerRecordsV2(1,1).get(0);
        subscriber = offsetTracker.setHandlers(recordTriple1.getLeft(), Map.of())
                .flatMapCompletable(procAndPayload ->
                        offsetTracker.postMessageProcessing(recordTriple1.getLeft(), true))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple0.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());

        var recordTriples = getMockKafkaConsumerRecordsV2(2,2);
        var recordTriple2 = recordTriples.get(0);
        var recordTriple3 = recordTriples.get(1);
        subscriber = offsetTracker.appendRecord(recordTriple2.getLeft())
                .flatMap(record -> offsetTracker.appendRecord(recordTriple3.getLeft()))
                .flatMapCompletable(rec -> executeBatch(recordTriple3.getLeft(), handlerMap, Pair.of(recordTriple3.getMiddle(), recordTriple3.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        // commit pointer still at recordTriple1 since recordTriple2 is yet processed
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple0.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());

        // commit pointer will be moved to recordTriple3 when recordTriple2 is processed since recordTriple3 has been processed before
        subscriber = executeBatch(recordTriple2.getLeft(), handlerMap, Pair.of(recordTriple2.getMiddle(), recordTriple2.getRight()))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertNull(offsetTracker.getCommitPointer());
        assertEquals(0, offsetTracker.getBatchSizeCounter());

        verify(processor1, times(1)).preCommitHook(any(), anyList());
        verify(processor2, times(1)).preCommitHook(any(), anyList());
    }

    @Test
    public void testNonStaticPreCommitHookLock() {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        when(processor1.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete()
                        .delay(10, TimeUnit.SECONDS, Schedulers.io()));

        when(processor2.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete()
                        .delay(2, TimeUnit.SECONDS, Schedulers.io()));
        var handler1Map = Map.of(processor1, payloadBase);
        var handler2Map = Map.of(processor2, payloadBase);

        var recordTriple0 = getMockKafkaConsumerRecordsV2(0,1).get(0);
        var subscriber = offsetTracker.appendRecord(recordTriple0.getLeft())
                .flatMapCompletable(record -> executeBatch(recordTriple0.getLeft(), handler1Map,
                        Pair.of(recordTriple0.getMiddle(), recordTriple0.getRight())))
                .test();
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple0.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());
        assertFalse(offsetTracker.hasPollFinishedProcessing());
        // Have offsetTracker start commit before offsetTracker2
        testComputationScheduler.advanceTimeBy(1, TimeUnit.SECONDS);

        OffsetTracker offsetTracker2 = new OffsetTracker(kafkaConsumer, contextLogger, messagePipeline);

        var recordTriple1 = getMockKafkaConsumerRecordsV2(1,1).get(0);
        subscriber = offsetTracker2.appendRecord(recordTriple1.getLeft())
                .flatMapCompletable(record -> executeBatch(recordTriple1.getLeft(), handler2Map,
                        Pair.of(recordTriple1.getMiddle(), recordTriple1.getRight()), offsetTracker2))
                .test();
        testScheduler.advanceTimeBy(1, TimeUnit.SECONDS);
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple1.getLeft(), offsetTracker2.getCommitPointer());
        assertEquals(1, offsetTracker2.getBatchSizeCounter());

        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        verify(processor1, times(1)).preCommitHook(any(), anyList());
        verify(processor2, times(1)).preCommitHook(any(), anyList());


        assertEquals(0, offsetTracker.getBatchSizeCounter());
        assertEquals(0, offsetTracker2.getBatchSizeCounter());
        assertTrue(offsetTracker.hasPollFinishedProcessing());
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void testDisableTimeBasedBatch() {
        TLContext context = mock(DnpContextRx.class);
        TLMessageProcessor processor1 = mock(DnpBaseMessageProcessorV2.class);
        when(((DnpBaseMessageProcessorV2)processor1).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(processor1.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        MPFPayloadBase payloadBase = mock(MPFPayloadBase.class);
        var handlerMap = Map.of(processor1, payloadBase);

        var recordTriple0 = getMockKafkaConsumerRecordsV2(0,1).get(0);
        var subscriber = offsetTracker.appendRecord(recordTriple0.getLeft())
                .flatMapCompletable(record -> executeBatch(recordTriple0.getLeft(), handlerMap,
                        Pair.of(recordTriple0.getMiddle(), recordTriple0.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple0.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());

        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertEquals(0, offsetTracker.getBatchSizeCounter());
        verify(processor1, times(1)).preCommitHook(any(), anyList());

        subscriber = offsetTracker.appendRecord(recordTriple0.getLeft())
                .flatMapCompletable(record -> executeBatch(recordTriple0.getLeft(), handlerMap,
                        Pair.of(recordTriple0.getMiddle(), recordTriple0.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple0.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());

        offsetTracker.disableTimeBasedBatching();

        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertEquals(1, offsetTracker.getBatchSizeCounter());
        verify(processor1, times(1)).preCommitHook(any(), anyList());

    }

    @Test
    public void batchProcess() {
        var handlerMap = Map.of(processor1, payloadBase, processor2, payloadBase, processor3, payloadBase);

        var batch1 = getMockKafkaConsumerRecordsV2(0,5);
        var batch2 = getMockKafkaConsumerRecordsV2(5,12);

        var subscriber = Observable.fromIterable(batch1)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, handlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(batch1.get(batch1.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(1)).preCommitHook(any(), anyList());
        verify(adapter, times(3)).setMessageStateInRedis();

        subscriber = Observable.fromIterable(batch2)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, handlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(batch2.get(batch2.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(5)).preCommitHook(any(), anyList());
        verify(adapter, times(15)).setMessageStateInRedis();
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        // wait for the timer of batchIntervalMs to kick in
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertNull(offsetTracker.getCommitPointer());
        verify(processor1, times(6)).preCommitHook(any(), anyList());
        verify(adapter, timeout(1000).times(18)).setMessageStateInRedis();
        assertEquals(0, offsetTracker.getBatchSizeCounter());
    }

    @Test
    public void batchProcessCommitFailure() {
        when(kafkaConsumer.consumerCommit(anyList()))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.error(new CommitFailedException()))
                .thenReturn(Completable.complete());
        var handlerMap = Map.of(processor1, payloadBase, processor2, payloadBase, processor3, payloadBase);

        var batch1 = getMockKafkaConsumerRecordsV2(0,5);
        var batch2 = getMockKafkaConsumerRecordsV2(5,11);

        var subscriber = Observable.fromIterable(batch1)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, handlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        assertEquals(batch1.get(batch1.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(1)).preCommitHook(any(), anyList());
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        subscriber = Observable.fromIterable(batch2)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, handlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        assertEquals(batch2.get(batch2.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(5)).preCommitHook(any(), anyList());
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        // wait for the timer of batchIntervalMs to kick in
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertNull(offsetTracker.getCommitPointer());
        verify(processor1, times(6)).preCommitHook(any(), anyList());
        verify(kafkaConsumer, timeout(1000).times(6)).consumerCommit(commitCaptor.capture());
        assertEquals(0, offsetTracker.getBatchSizeCounter());
        assertEquals(16, commitCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());
        verify(mpfSqsClient, never()).deleteSqsMessages(anyList());
    }

    @Test
    public void batchProcessRecursiveCommitFailure() {
        var handlerMap = Map.of(processor1, payloadBase, processor2, payloadBase, processor3, payloadBase);
        when(kafkaConsumer.consumerCommit(commitCaptor.capture()))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.error(new CommitFailedException()));

        var batch1 = getMockKafkaConsumerRecordsV2(0,6);

        var subscriber = Observable.fromIterable(batch1)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, handlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertError(CommitFailedException.class);
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
    }

    @Test
    public void batchSqsProcess() throws InterruptedException {
        var handlerMap = Map.of(processor1, payloadBase, processor2, payloadBase, processor3, payloadBase);

        var batch1 = getMockSqsKafkaConsumerRecords(0,5);
        var batch2 = getMockSqsKafkaConsumerRecords(5,4);
        batch2.addAll(getMockKafkaConsumerRecordsV2(9,8));

        var subscriber = Observable.fromIterable(batch1)
                .observeOn(testComputationScheduler)
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, handlerMap))
                .test();

        testComputationScheduler.triggerActions();
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);

        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();

        testComputationScheduler.triggerActions();

        assertEquals(batch1.get(batch1.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(1)).preCommitHook(any(), anyList());

        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        testComputationScheduler.triggerActions();

        subscriber = Observable.fromIterable(batch2)
                .observeOn(testComputationScheduler)
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, handlerMap))
                .test();

        testComputationScheduler.triggerActions();
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);

        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();

        testComputationScheduler.triggerActions();
        verify(processor1, atLeast(5)).preCommitHook(any(), anyList());
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        testComputationScheduler.triggerActions();
        
        assertNull(offsetTracker.getCommitPointer());
        verify(processor1, times(6)).preCommitHook(any(), anyList());
        assertEquals(0, offsetTracker.getBatchSizeCounter());

        verify(mpfSqsClient, timeout(1000).atLeastOnce()).deleteSqsMessages(anyList());
        assertEquals(9, deleteCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());

        testComputationScheduler.triggerActions();
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        verify(kafkaConsumer, timeout(1000).atLeastOnce()).consumerCommit(anyList());
        int totalCommitted = commitCaptor.getAllValues().stream()
                .map(List::size)
                .reduce(0, Integer::sum)
                .intValue();

        assertEquals(8, totalCommitted);
    }

    @Test
    public void batchSqsProcessPreCommitHookS3Error() throws InterruptedException {
        var oneHandlerMap = Map.of(processor1, payloadBase);
        var twoHandlerMap = Map.of(processor2, payloadBase, processor3, payloadBase);

        when(adapter.setMessageStateInRedis())
                .thenReturn(Completable.error(new RedisTimeoutException("Timed out connecting to redis")))
                .thenReturn(Completable.complete());

        var batch1 = getMockSqsKafkaConsumerRecords(0,5); // update 1, delete 4
        batch1.addAll(getMockKafkaConsumerRecordsV2(5,3)); // commit
        var batch2 = getMockSqsKafkaConsumerRecords(8,4); // update
        var processFailureBatch = getMockSqsKafkaConsumerRecords(12,2); // do nothing, no preCommitHook
        addS3ExceptionEncounteredErrorToHeaders(processFailureBatch);
        batch2.addAll(processFailureBatch);

        processFailureBatch = getMockKafkaConsumerRecordsV2(14,4); // only commit, no preCommitHook
        addS3ExceptionEncounteredErrorToHeaders(processFailureBatch);
        batch2.addAll(processFailureBatch);
        batch2.addAll(getMockKafkaConsumerRecordsV2(18,2)); // send and commit

        when(processor3.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(getMockS3ThrottlingException()));

        var subscriber = Observable.fromIterable(batch1)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, oneHandlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        // A recursive call may have been triggered before the second batch was committed, which will process a third
        verify(processor1, atLeast(2)).preCommitHook(any(), anyList());
        verify(processor2, times(0)).preCommitHook(any(), anyList());
        verify(processor3, times(0)).preCommitHook(any(), anyList());

        subscriber = Observable.fromIterable(batch2)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, twoHandlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();

        // wait for the timer of batchIntervalMs to kick in
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertNull(offsetTracker.getCommitPointer());

        // wait for retries to be exhausted for processor3
        Thread.sleep(TIME_TO_SLEEP_MS);
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);

        // 5 total batches (1 with 2 from batch 1), only 3 call preCommitHook
        verify(adapter, timeout(1000).times(3)).setErrorMessageState();
        verify(processor1, times(3)).preCommitHook(any(), anyList());
        verify(processor2, times(3)).preCommitHook(any(), anyList());
        // For each processor3 preCommitHook, 1 initial and 3 retries each time. last batch of 2 is time-based
        verify(processor3, times(12)).preCommitHook(any(), anyList());
        assertEquals(0, offsetTracker.getBatchSizeCounter());
        verify(kafkaConsumer, times(3)).incrementS3ThrottlingExceptionCounter();

        ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> updateCaptor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> sendCaptor = ArgumentCaptor.forClass(List.class);

        verify(mpfSqsClient, timeout(1000).atLeastOnce()).deleteSqsMessages(anyList());
        assertEquals(4, deleteCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());

        verify(mpfSqsClient, timeout(1000).atLeastOnce()).changeMessageVisibilityBatch(updateCaptor.capture());
        assertEquals(5, updateCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());

        verify(pipelineManager, timeout(1000).atLeastOnce()).handleSqsRateLimitError(sendCaptor.capture());
        assertEquals(2, sendCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());

        verify(kafkaConsumer, timeout(1000).atLeastOnce()).consumerCommit(anyList());
        assertEquals(9, commitCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());
    }

    @Test
    public void batchSqsProcessPreCommitHookS3ErrorDeDupIds() throws InterruptedException {
        var oneHandlerMap = Map.of(processor1, payloadBase);
        var twoHandlerMap = Map.of(processor2, payloadBase, processor3, payloadBase);
        String duplicateMessageId = "duplicateMessageId";
        String updateMessageId = "updateOnlyMessageId";

        var batch1 = getMockSqsKafkaConsumerRecords(0,2); // delete 1
        setMessageIdInHeaders(batch1, duplicateMessageId);
        var batch2 = getMockSqsKafkaConsumerRecords(2,1); // update none, duplicate of deleted records
        setMessageIdInHeaders(batch2, duplicateMessageId);
        var dupMessageIdBatch = getMockSqsKafkaConsumerRecords(3,2); // update 1
        setMessageIdInHeaders(dupMessageIdBatch, updateMessageId);
        batch2.addAll(dupMessageIdBatch);

        when(processor3.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(getMockS3ThrottlingException()));

        var subscriber = Observable.fromIterable(batch1)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, oneHandlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(batch1.get(batch1.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(0)).preCommitHook(any(), anyList());
        verify(processor2, times(0)).preCommitHook(any(), anyList());
        verify(processor3, times(0)).preCommitHook(any(), anyList());

        subscriber = Observable.fromIterable(batch2)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, twoHandlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(batch2.get(batch2.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(1)).preCommitHook(any(), anyList());
        verify(processor2, times(1)).preCommitHook(any(), anyList());
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        // wait for the timer of batchIntervalMs to kick in
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertNull(offsetTracker.getCommitPointer());

        // wait for retries to be exhausted for processor3
        Thread.sleep(TIME_TO_SLEEP_MS);
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);

        // 2 total batches
        verify(adapter, timeout(1000).times(2)).setErrorMessageState();
        verify(processor1, times(1)).preCommitHook(any(), anyList());
        verify(processor2, times(2)).preCommitHook(any(), anyList());
        // For each processor3 preCommitHook, 1 initial and 3 retries each time. last batch of 2 is time-based
        verify(processor3, times(8)).preCommitHook(any(), anyList());
        assertEquals(0, offsetTracker.getBatchSizeCounter());
        verify(kafkaConsumer, times(2)).incrementS3ThrottlingExceptionCounter();

        ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> updateCaptor = ArgumentCaptor.forClass(List.class);

        verify(mpfSqsClient, timeout(1000).atLeastOnce()).deleteSqsMessages(anyList());
        assertEquals(1, deleteCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());

        verify(mpfSqsClient, timeout(1000).atLeastOnce()).changeMessageVisibilityBatch(updateCaptor.capture());
        assertEquals(1, updateCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());

        verify(pipelineManager, never()).handleSqsRateLimitError(anyList());
        verify(kafkaConsumer, timeout(1000).atLeastOnce()).consumerCommit(commitCaptor.capture());
        assertEquals(0, commitCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());
    }

    @Test
    public void batchSqsProcessPreCommitHookS3ErrorSqsError() {
        var oneHandlerMap = Map.of(processor1, payloadBase);
        var twoHandlerMap = Map.of(processor2, payloadBase, processor3, payloadBase);

        var batch1 = getMockKafkaConsumerRecordsV2(0,4);
        var batch2 = getMockKafkaConsumerRecordsV2(4,5);
        when(processor1.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(getMockS3ThrottlingException()))
                        .thenReturn(Completable.complete());
        when(processor3.preCommitHook(any(DnpContextRx.class), anyList()))
                .thenReturn(Completable.error(getMockS3ThrottlingException()));

        var subscriber = Observable.fromIterable(batch1)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, oneHandlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(batch1.get(batch1.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(2)).preCommitHook(any(), anyList());
        verify(processor2, times(0)).preCommitHook(any(), anyList());
        verify(processor3, times(0)).preCommitHook(any(), anyList());

        when(pipelineManager.handleSqsRateLimitError(anyList()))
                .thenReturn(Completable.error(SqsException.builder().build()));

        subscriber = Observable.fromIterable(batch2)
                .observeOn(Schedulers.io())
                .concatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .toList()
                .flatMapCompletable(records -> executeBatchInReverse(records, twoHandlerMap))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertError(SqsException.class);
        assertEquals(batch2.get(batch2.size()-1).getLeft(), offsetTracker.getCommitPointer());
        // processor1: 2 batches and 1 retry
        verify(processor1, times(3)).preCommitHook(any(), anyList());
        // processor2: errors out before second batch
        verify(processor2, times(1)).preCommitHook(any(), anyList());
        verify(processor3, atLeastOnce()).preCommitHook(any(), anyList());
        assertEquals(3, offsetTracker.getBatchSizeCounter());
        verify(kafkaConsumer, times(1)).incrementS3ThrottlingExceptionCounter();
        verify(adapter, timeout(1000).times(1)).setErrorMessageState();

        verify(pipelineManager, timeout(1000).atLeastOnce()).handleSqsRateLimitError(anyList());

        // only first batch of three was successful to be committed, everything else should be reprocessed.
        verify(kafkaConsumer, timeout(1000).atLeastOnce()).consumerCommit(anyList());
        assertEquals(3, commitCaptor.getAllValues().stream().map(List::size).reduce(0, Integer::sum).intValue());
    }

    public static List<Triple<KafkaConsumerRecord<String, String>, String, String>> getMockKafkaConsumerRecordsV2(int initialOffset, int numberOfRecords) {
        var consumerRecords = LongStream.rangeClosed(initialOffset, initialOffset + numberOfRecords - 1).mapToObj(offset -> {
            String messageProcessingId = Guid.type1();
            return Triple.of(MPFControllerTest.getMockKafkaConsumerRecordV2(Json.encode(createMockV2Message(contextLogger)),
                    offset), messageProcessingId, DECIDER_MESSAGE_TYPE);

        }).collect(Collectors.toList());
        consumerRecords.sort((recordTriple1, recordTriple2) -> (int) (recordTriple1.getLeft().offset() - recordTriple2.getLeft().offset()));
        return consumerRecords;
    }

    private static List<Triple<KafkaConsumerRecord<String, String>, String, String>> getMockSqsKafkaConsumerRecords(int initialOffset, int numberOfRecords) {
        return LongStream.rangeClosed(initialOffset, initialOffset + numberOfRecords - 1).mapToObj(offset -> {
            String messageProcessingId = Guid.type1();
            return Triple.of(MPFControllerTest.getMockKafkaConsumerRecordWithSqsHeadersV2(Json.encode(createMockV2Message(contextLogger)),
                    offset), messageProcessingId, DECIDER_MESSAGE_TYPE);
        }).sorted((recordTriple1, recordTriple2) ->
                (int) (recordTriple1.getLeft().offset() - recordTriple2.getLeft().offset()))
                .collect(Collectors.toList());
    }

    /**
     * Add header for encountering S3 throttling exception during processing to given records
     *
     * @param recordTriples Triples with records onto which the header will be added
     */
    private static void addS3ExceptionEncounteredErrorToHeaders(
            List<Triple<KafkaConsumerRecord<String, String>, String, String>> recordTriples) {
        recordTriples.forEach(recordTriple -> recordTriple.getLeft().getDelegate().record().headers()
                .add(S3_EXCEPTION_ENCOUNTERED_HEADER, TRUE.toString().getBytes(StandardCharsets.UTF_8)));
    }

    private static void setMessageIdInHeaders(
            List<Triple<KafkaConsumerRecord<String, String>, String, String>> recordTriples,
            String messageId) {
        recordTriples.forEach(recordTriple -> recordTriple.getLeft().getDelegate().record().headers()
                .remove(MESSAGE_ID_HEADER)
                .add(MESSAGE_ID_HEADER, messageId.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Executes the given batch in the reverse order that it's given.
     *
     * @param batch Batch of records to execute
     * @return Completable
     */
    private Completable executeBatchInReverse(List<Triple<KafkaConsumerRecord<String, String>, String, String>> batch,
                                              Map<TLMessageProcessor, MPFPayloadBase> handlerMap) {
        return Observable.fromIterable(Lists.reverse(batch))
                .concatMapCompletable(record -> executeBatch(record.getLeft(), handlerMap,
                        Pair.of(record.getMiddle(), record.getRight())));
    }

    private Completable executeBatch(KafkaConsumerRecord<String, String> consumerRecord,
                                     Map<TLMessageProcessor, MPFPayloadBase> messageProcessorsPayloadMap,
                                     Pair<String, String> messageProcessingIdTypePair) {

        return executeBatch(consumerRecord, messageProcessorsPayloadMap, messageProcessingIdTypePair, offsetTracker);
    }

    private Completable executeBatch(KafkaConsumerRecord<String, String> consumerRecord,
                                     Map<TLMessageProcessor, MPFPayloadBase> messageProcessorsPayloadMap,
                                     Pair<String, String> messageProcessingIdTypePair,
                                     OffsetTracker offsetTracker) {

        offsetTracker.updateRecordWithMessageId(consumerRecord, messageProcessingIdTypePair);
        offsetTracker.setMessageAdapterOnMessageTracker(consumerRecord, adapter);
        // If s3 exception is encountered during processing, preCommitHook will be skipped for record.
        if (consumerRecord.headers().stream().anyMatch(header -> header.key().equals(S3_EXCEPTION_ENCOUNTERED_HEADER))) {
            return offsetTracker.setHandlers(consumerRecord, Map.of())
                    .flatMapCompletable(map -> offsetTracker.postMessageProcessing(consumerRecord, true));
        }
        return offsetTracker.setHandlers(consumerRecord, messageProcessorsPayloadMap)
                .flatMapCompletable(map -> offsetTracker.postMessageProcessing(consumerRecord));
    }
}
