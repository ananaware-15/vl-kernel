package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientTestBase;
import com.tracelink.dnp.sdk.context.worldview.common.MPFBatchMetricRegistry;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.controller.MPFControllerTest;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.utils.util.Guid;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Completable;
import io.reactivex.Observable;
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
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockV2Message;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PrepareForTest({MessageUtils.class})
@PowerMockIgnore({"javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class OffsetTrackerTest {

    private static ContextLogger contextLogger;
    private OffsetTracker offsetTracker;
    private KafkaConsumerRecord<String, String> kafkaConsumerRecord;
    private Pair<String, String> messageProcessingIdTypePair;
    private MPFBatchMetricRegistry mpfMetricRegistry;
    private static Map<String, Double> counterValue;
    private static Map<String, Counter> counters;
    private static TestScheduler testComputationScheduler;
    private static final int TIME_TO_SLEEP_MS = 3000;

    @BeforeClass
    public static void before() {
        testComputationScheduler = new TestScheduler();
        RxJavaPlugins.setComputationSchedulerHandler(s -> testComputationScheduler);
    }

    @Before
    public void beforeEach() throws Exception {
        String s3config = ResourceUtils.loadResource("/unittest-s3-config.json");
        JsonObject moduleContextConfig = new JsonObject();
        moduleContextConfig.put("aws", s3config);
        ModuleContext moduleContext = ModuleContext.builder(moduleContextConfig).build();
        //create ContextLogger
        contextLogger = Utils.createStartUpLogger(OffsetTrackerTest .class, moduleContext);

        TestUtils.setupMicrometerMetrics();
        mpfMetricRegistry = PowerMockito.spy(new MPFBatchMetricRegistry(OffsetTrackerTest.class, moduleContext));

        // mock counters
        PowerMockito.doAnswer(inv ->
             counters.get("")
        ).when(mpfMetricRegistry).getCounter(any());
        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        MPFContextReqsCarrier contextReqs = mock(MPFContextReqsCarrier.class);
        mockStatic(MessageUtils.class);
        when(MessageUtils.getPayloadSchemaNameForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType().getPayloadSchemaName()));

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        kafkaConsumerRecord = MPFControllerTest.getMockKafkaConsumerRecordV2();
        messageProcessingIdTypePair = Pair.of(MPFBaseUtil.messageProcessingId, MPFBaseUtil.DECIDER_MESSAGE_TYPE);

        MPFKafkaConsumer kafkaConsumer = mock(MPFKafkaConsumer.class);

        when(kafkaConsumer.consumerCommit(anyList())).thenReturn(Completable.complete());
        when(kafkaConsumer.isMessageConsumptionPaused()).thenReturn(Single.just(true), Single.just(false));
        TLMessagePipeline messagePipeline = mock(TLMessagePipeline.class);
        when(messagePipeline.getConfig()).thenReturn(MPFBaseUtil.getMockMessagePipeline()
                .withBatchMaxSize(3).withBatchIntervalMillisec(1000));
        TLMessagePipelineManager mockManager = mock(TLMessagePipelineManager.class);
        when(messagePipeline.getPipelineManager()).thenReturn(mockManager);
        when(messagePipeline.getPipelineManager().getContextReqs()).thenReturn(contextReqs);
        when(messagePipeline.getPipelineManager().getModuleContext()).thenReturn(moduleContext);
        offsetTracker = new OffsetTracker(kafkaConsumer, contextLogger, messagePipeline);
        verify(messagePipeline, atLeastOnce()).getPipelineManager();
        verify(messagePipeline, atLeastOnce()).getConfig();

    }

    @Test
    public void singleMessageProcess() {
        TLContext context = mock(DnpContextRx.class);
        TLMessageProcessor processor1 = mock(DnpBaseMessageProcessorV2.class);
        TLMessageProcessor processor2 = mock(DnpBaseMessageProcessorV2.class);
        when(((DnpBaseMessageProcessorV2)processor1).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(((DnpBaseMessageProcessorV2)processor2).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(processor1.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        when(processor2.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        MPFPayloadBase payloadBase = mock(MPFPayloadBase.class);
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

        verify(processor1, times(1)).preCommitHook(any(), anyList());
        verify(processor2, times(1)).preCommitHook(any(), anyList());

        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertEquals(0, offsetTracker.getBatchSizeCounter());
        verify(processor1, times(2)).preCommitHook(any(), anyList());
        verify(processor2, times(2)).preCommitHook(any(), anyList());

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

        offsetTracker.disableTimeBasedBatching();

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

        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertEquals(1, offsetTracker.getBatchSizeCounter());
        verify(processor1, times(1)).preCommitHook(any(), anyList());

    }

    @Test
    public void batchProcess() {
        TLContext context = mock(DnpContextRx.class);
        TLMessageProcessor processor1 = mock(DnpBaseMessageProcessorV2.class);
        TLMessageProcessor processor2 = mock(DnpBaseMessageProcessorV2.class);
        TLMessageProcessor processor3 = mock(DnpBaseMessageProcessorV2.class);
        when(((DnpBaseMessageProcessorV2)processor1).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(((DnpBaseMessageProcessorV2)processor2).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(((DnpBaseMessageProcessorV2)processor3).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(processor1.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        when(processor2.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        when(processor3.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        MPFPayloadBase payloadBase = mock(MPFPayloadBase.class);
        var handlerMap = Map.of(processor1, payloadBase, processor2, payloadBase, processor3, payloadBase);

        var batch1 = getMockKafkaConsumerRecordsV2(0,5);
        var batch2 = getMockKafkaConsumerRecordsV2(5,12);

        var subscriber = Observable.fromIterable(batch1)
                .observeOn(Schedulers.io())
                .flatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .flatMapCompletable(recordTriple -> executeBatch(recordTriple.getLeft(), handlerMap, Pair.of(recordTriple.getMiddle(), recordTriple.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(batch1.get(batch1.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(1)).preCommitHook(any(), anyList());

        subscriber = Observable.fromIterable(batch2)
                .observeOn(Schedulers.io())
                .flatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .flatMapCompletable(recordTriple -> executeBatch(recordTriple.getLeft(), handlerMap, Pair.of(recordTriple.getMiddle(), recordTriple.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(batch2.get(batch2.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(5)).preCommitHook(any(), anyList());
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        // wait for the timer of batchIntervalMs to kick in
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertNull(offsetTracker.getCommitPointer());
        verify(processor1, times(6)).preCommitHook(any(), anyList());
        assertEquals(0, offsetTracker.getBatchSizeCounter());
    }

    @Test
    public void batchProcessCommitFailure() throws InterruptedException {
        MPFKafkaConsumer kafkaConsumer = mock(MPFKafkaConsumer.class);
        when(kafkaConsumer.consumerCommit(anyList()))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.error(new CommitFailedException()))
                .thenReturn(Completable.complete());
        when(kafkaConsumer.isMessageConsumptionPaused()).thenReturn(Single.just(true), Single.just(false));
        TLMessagePipeline messagePipeline = mock(TLMessagePipeline.class);
        when(messagePipeline.getConfig()).thenReturn(MPFBaseUtil.getMockMessagePipeline()
                .withBatchMaxSize(3).withBatchIntervalMillisec(1000));
        TLMessagePipelineManager mockManager = mock(TLMessagePipelineManager.class);
        when(messagePipeline.getPipelineManager()).thenReturn(mockManager);
        JsonObject moduleContextConfig = new JsonObject();
        String s3config = ResourceUtils.loadResource("/unittest-s3-config.json");
        moduleContextConfig.put("aws", s3config);
        ModuleContext moduleContext = ModuleContext.builder(moduleContextConfig).build();
        MPFContextReqsCarrier contextReqs = mock(MPFContextReqsCarrier.class);
        when(messagePipeline.getPipelineManager().getContextReqs()).thenReturn(contextReqs);
        when(messagePipeline.getPipelineManager().getModuleContext()).thenReturn(moduleContext);
        offsetTracker = new OffsetTracker(kafkaConsumer, contextLogger, messagePipeline);
        TLContext context = mock(DnpContextRx.class);
        TLMessageProcessor processor1 = mock(DnpBaseMessageProcessorV2.class);
        TLMessageProcessor processor2 = mock(DnpBaseMessageProcessorV2.class);
        TLMessageProcessor processor3 = mock(DnpBaseMessageProcessorV2.class);
        when(((DnpBaseMessageProcessorV2)processor1).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(((DnpBaseMessageProcessorV2)processor2).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(((DnpBaseMessageProcessorV2)processor3).buildTlContextForPreCommitHook(any(), any(), any()))
                .thenReturn(Single.just(context));
        when(processor1.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        when(processor2.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        when(processor3.preCommitHook(any(), anyList()))
                .thenReturn(Completable.complete());
        MPFPayloadBase payloadBase = mock(MPFPayloadBase.class);
        var handlerMap = Map.of(processor1, payloadBase, processor2, payloadBase, processor3, payloadBase);

        var batch1 = getMockKafkaConsumerRecordsV2(0,5);
        var batch2 = getMockKafkaConsumerRecordsV2(5,11);

        var subscriber = Observable.fromIterable(batch1)
                .observeOn(Schedulers.io())
                .flatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .flatMapCompletable(recordTriple -> executeBatch(recordTriple.getLeft(), handlerMap, Pair.of(recordTriple.getMiddle(), recordTriple.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        assertEquals(batch1.get(batch1.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(1)).preCommitHook(any(), anyList());
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        subscriber = Observable.fromIterable(batch2)
                .observeOn(Schedulers.io())
                .flatMapSingle(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft()).map(rec -> recordTriple))
                .flatMapCompletable(recordTriple -> executeBatch(recordTriple.getLeft(), handlerMap, Pair.of(recordTriple.getMiddle(), recordTriple.getRight())))
                .test();
        subscriber.awaitTerminalEvent();
        assertEquals(batch2.get(batch2.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(5)).preCommitHook(any(), anyList());
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        // wait for the timer of batchIntervalMs to kick in
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP_MS, TimeUnit.MILLISECONDS);
        assertNull(offsetTracker.getCommitPointer());
        verify(processor1, times(6)).preCommitHook(any(), anyList());
        assertEquals(0, offsetTracker.getBatchSizeCounter());
    }

    public static List<Triple<KafkaConsumerRecord<String, String>, String, String>> getMockKafkaConsumerRecordsV2(int initialOffset, int numberOfRecords) {
        var consumerRecords = LongStream.rangeClosed(initialOffset, initialOffset + numberOfRecords - 1).mapToObj(offset -> {
            String messageProcessingId = Guid.type1();
            return Triple.of(MPFControllerTest.getMockKafkaConsumerRecordV2(Json.encode(createMockV2Message(contextLogger)),
                    offset).recordAt(0), messageProcessingId, DECIDER_MESSAGE_TYPE);

        }).collect(Collectors.toList());
        consumerRecords.sort((recordTriple1, recordTriple2) -> (int) (recordTriple1.getLeft().offset() - recordTriple2.getLeft().offset()));
        return consumerRecords;
    }

    private Completable executeBatch(KafkaConsumerRecord<String, String> consumerRecord,
                                     Map<TLMessageProcessor, MPFPayloadBase> messageProcessorsPayloadMap,
                                     Pair<String, String> messageProcessingIdTypePair) {

        offsetTracker.updateRecordWithMessageId(consumerRecord, messageProcessingIdTypePair);
        return offsetTracker.setHandlers(consumerRecord, messageProcessorsPayloadMap)
                .flatMapCompletable(map -> offsetTracker.postMessageProcessing(consumerRecord));
    }

    public static Counter mockCounter(DefaultMetricRegistry metricRegistry, String metricName) {
        Counter counter = PowerMockito.spy(metricRegistry.counter(WorldviewClientTestBase.class, metricName));
        PowerMockito.doAnswer(inv1 -> {
            double val = inv1.getArgument(0);
            return counterValue.compute(metricName, (key1, value) -> {
                if (value == null) {
                    value = 0D;
                }
                return value + val;
            });
        }).when(counter).increment(anyDouble());
        PowerMockito.doAnswer(inv1 -> {
            double val = counterValue.getOrDefault(metricName, 0.0);
            return val;
        }).when(counter).count();
        return counter;
    }
}
