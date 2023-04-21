package com.tracelink.dnp.sdk.mpf.kafka;

import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.mpf.controller.MPFControllerTest;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.wv.utils.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.Json;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.testcontainers.shaded.okhttp3.Call;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockV2Message;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.*;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PrepareForTest({MessageUtils.class})
@PowerMockIgnore({"javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class OffsetTrackerTest {

    private static ContextLogger contextLogger;
    private OffsetTracker offsetTracker;
    private KafkaConsumerRecord<String, String> kafkaConsumerRecord;
    private Pair<String, String> messageProcessingIdTypePair;
    private static final Set<String> PRE_COMMIT_HOOK_LOCK = Sets.newConcurrentHashSet();
    int counter = 5;

    @Before
    public void beforeEach() throws Exception {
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
        offsetTracker = new OffsetTracker(kafkaConsumer, 3, 1000,
                contextLogger, contextReqs);
    }


    @Test
    public void singleMessageProcess() throws InterruptedException {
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
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple0.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());

        var recordTriple1 = getMockKafkaConsumerRecordsV2(1,1).get(0);
        subscriber = offsetTracker.appendRecord(recordTriple1.getLeft())
                .flatMapCompletable(record -> executeBatch(recordTriple1.getLeft(), handlerMap,
                        Pair.of(recordTriple1.getMiddle(), recordTriple1.getRight())))
                .test();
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
        // commit pointer still at recordTriple1 since recordTriple2 is yet processed
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple1.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        // commit pointer will be moved to recordTriple3 when recordTriple2 is processed since recordTriple3 has been processed before
        subscriber = executeBatch(recordTriple2.getLeft(), handlerMap, Pair.of(recordTriple2.getMiddle(), recordTriple2.getRight()))
                .test();
        subscriber.assertComplete();
        subscriber.assertNoErrors();
        assertEquals(recordTriple3.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());

        verify(processor1, times(1)).preCommitHook(any(), anyList());
        verify(processor2, times(1)).preCommitHook(any(), anyList());

        Thread.sleep(1200);
        assertEquals(0, offsetTracker.getBatchSizeCounter());
        verify(processor1, times(2)).preCommitHook(any(), anyList());
        verify(processor2, times(2)).preCommitHook(any(), anyList());

    }

    @Test
    public void recursiveCall() throws InterruptedException {

        executePreCommitHookAndCommitRecords(Guid.type1()).subscribe();
    }

    private Completable executePreCommitHookAndCommitRecords(String lockGuid) {

        contextLogger.info("MPF_BATCH: Entering method on Thread {}", Thread.currentThread().getName());
        return Single.fromCallable(() -> {
            boolean lockAcquired = acquireLock(lockGuid);
            contextLogger.info("MPF_BATCH: acquiring preCommitHook lock {} by Thread {}: {}",
                    lockGuid, Thread.currentThread().getName(), lockAcquired);

            if (lockAcquired) {
                contextLogger.info("MPF_BATCH: counter {}", counter);
                counter--;
            }
            return lockGuid;
        }).flatMapCompletable(i -> Completable.fromCallable(this::callTest)
//            if (counter > 0) {
//                contextLogger.info("MPF_BATCH: Recursive call on Thread {}", Thread.currentThread().getName());
//                return Completable.defer(() -> {
//                    contextLogger.info("Is this getting called? on Thread {}", Thread.currentThread().getName());
//                    return Completable.complete();
//                }).subscribe();
//            }
//            return Completable.complete();


        ).doOnError(e -> contextLogger.error(e.getMessage(), e))
                .doFinally(() -> {
                    boolean lockReleased = releaseLock(lockGuid);
                    contextLogger.info("MPF_BATCH: releasing preCommitHook lock {} by Thread {}: {}",
                            lockGuid, Thread.currentThread().getName(), lockReleased);
                });

    }

    private Completable callTest() {
//        contextLogger.info("Is this getting called? on Thread {}", Thread.currentThread().getName());
//        return Completable.complete();
        return Completable.fromCallable(() -> {
            contextLogger.info("Is this getting called? on Thread {}", Thread.currentThread().getName());
            return Completable.complete();
        });
    }

    @Test
    public void batchProcess() throws InterruptedException {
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
        Thread.sleep(1200);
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
        return offsetTracker.updateRecordWithMessageId(consumerRecord, messageProcessingIdTypePair).andThen(
                offsetTracker.setHandlers(consumerRecord, messageProcessorsPayloadMap))
                .flatMapCompletable(map -> offsetTracker.postMessageProcessing(consumerRecord));
    }

    private boolean acquireLock(String lockGuid) {
        synchronized (this) {
            if (PRE_COMMIT_HOOK_LOCK.size() > 0) {
                return PRE_COMMIT_HOOK_LOCK.contains(lockGuid);
            } else {
                return PRE_COMMIT_HOOK_LOCK.add(lockGuid);
            }
        }
    }

    private boolean releaseLock(String lockGuid) {
        return PRE_COMMIT_HOOK_LOCK.remove(lockGuid);
    }

}