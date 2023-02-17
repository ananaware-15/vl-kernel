package com.tracelink.dnp.sdk.mpf.kafka;



import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.controller.MPFControllerTest;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.wv.utils.util.Guid;
import io.reactivex.Single;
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

import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockV2Message;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.*;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PrepareForTest({MPFConfigRetriever.class})
@PowerMockIgnore({"javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class OffsetTrackerTest {

    private static ContextLogger contextLogger;
    private OffsetTracker offsetTracker;
    private KafkaConsumerRecord<String, String> kafkaConsumerRecord;
    private Pair<String, String> messageProcessingIdTypePair;
    private final ExecutorService pool = Executors.newFixedThreadPool(5);


    @Before
    public void beforeEach() throws Exception {
        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType()));
        mockStatic(MPFConfigRetriever.class);
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        kafkaConsumerRecord = MPFControllerTest.getMockKafkaConsumerRecordV2();
        messageProcessingIdTypePair = Pair.of(MPFBaseUtil.messageProcessingId, MPFBaseUtil.DECIDER_MESSAGE_TYPE);

        MPFKafkaConsumer kafkaConsumer = mock(MPFKafkaConsumer.class);
        offsetTracker = new OffsetTracker(kafkaConsumer, 3, 1000, contextLogger);
    }


    @Test
    public void singleMessageProcess() throws InterruptedException {
        var recordTriple0 = getMockKafkaConsumerRecordsV2(0,1).get(0);
        offsetTracker.appendRecord(recordTriple0.getLeft(), Pair.of(recordTriple0.getMiddle(), recordTriple0.getRight()));
        TLMessageProcessor processor1 = mock(TLMessageProcessor.class);
        TLMessageProcessor processor2 = mock(TLMessageProcessor.class);

        var task = new MessageProcessor(recordTriple0.getLeft(), Set.of(processor1, processor2));
        pool.invokeAll(List.of(task));
        assertEquals(recordTriple0.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());

        var recordTriple1 = getMockKafkaConsumerRecordsV2(1,1).get(0);
        offsetTracker.appendRecord(recordTriple1.getLeft(), Pair.of(recordTriple1.getMiddle(), recordTriple1.getRight()));

        task = new MessageProcessor(recordTriple1.getLeft(), Set.of(processor1, processor2));
        pool.invokeAll(List.of(task));
        assertEquals(recordTriple1.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        var recordTriples = getMockKafkaConsumerRecordsV2(2,2);
        var recordTriple2 = recordTriples.get(0);
        var recordTriple3 = recordTriples.get(1);
        offsetTracker.appendRecord(recordTriple2.getLeft(), Pair.of(recordTriple2.getMiddle(), recordTriple2.getRight()));
        offsetTracker.appendRecord(recordTriple3.getLeft(), Pair.of(recordTriple3.getMiddle(), recordTriple3.getRight()));

        // commit pointer still at recordTriple1 since recordTriple2 is yet processed
        task = new MessageProcessor(recordTriple3.getLeft(), Set.of(processor1));
        pool.invokeAll(List.of(task));
        assertEquals(recordTriple1.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(2, offsetTracker.getBatchSizeCounter());

        // commit pointer will be moved to recordTriple3 when recordTriple2 is processed since recordTriple3 has been processed before
        task = new MessageProcessor(recordTriple2.getLeft(), Set.of(processor1));
        pool.invokeAll(List.of(task));
        assertEquals(recordTriple3.getLeft(), offsetTracker.getCommitPointer());
        assertEquals(1, offsetTracker.getBatchSizeCounter());

        verify(processor1, times(1)).preCommitHook(any(), anyList());
        verify(processor2, times(1)).preCommitHook(any(), anyList());
    }

    @Test
    public void batchProcess() throws InterruptedException {
        TLMessageProcessor processor1 = mock(TLMessageProcessor.class);
        TLMessageProcessor processor2 = mock(TLMessageProcessor.class);
        TLMessageProcessor processor3 = mock(TLMessageProcessor.class);
        var messageProcessors = List.of(processor1, processor2, processor3);

        var batch1 = getMockKafkaConsumerRecordsV2(0,5);
        var batch2 = getMockKafkaConsumerRecordsV2(5,12);

        batch1.forEach(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft(), Pair.of(recordTriple.getMiddle(), recordTriple.getRight())));
        batch2.forEach(recordTriple -> offsetTracker.appendRecord(recordTriple.getLeft(), Pair.of(recordTriple.getMiddle(), recordTriple.getRight())));

        var messageHandlers = batch1.stream()
                .collect(Collectors.toMap(Triple::getLeft, record -> messageProcessors));
        var tasks = messageHandlers.entrySet().stream().map(entry ->
                new MessageProcessor(entry.getKey(), Set.copyOf(entry.getValue()))).collect(Collectors.toList());
        pool.invokeAll(tasks);
        assertEquals(batch1.get(batch1.size()-1).getLeft(), offsetTracker.getCommitPointer());
        verify(processor1, times(1)).preCommitHook(any(), anyList());

        messageHandlers = batch2.stream()
                .collect(Collectors.toMap(Triple::getLeft, record -> messageProcessors));
        tasks = messageHandlers.entrySet().stream().map(entry ->
                new MessageProcessor(entry.getKey(), Set.copyOf(entry.getValue()))).collect(Collectors.toList());
        pool.invokeAll(tasks);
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
            return Triple.of(MPFControllerTest.getMockKafkaConsumerRecordV2(Json.encode(createMockV2Message(messageProcessingId, contextLogger)),
                    offset).recordAt(0), messageProcessingId, DECIDER_MESSAGE_TYPE);

        }).collect(Collectors.toList());
        consumerRecords.sort((recordTriple1, recordTriple2) -> (int) (recordTriple1.getLeft().offset() - recordTriple2.getLeft().offset()));
        return consumerRecords;
    }

    class MessageProcessor implements Callable<Void> {

        KafkaConsumerRecord<String, String> consumerRecord;
        Set<TLMessageProcessor> messageProcessors;

        public MessageProcessor(KafkaConsumerRecord<String, String> consumerRecord,
                                Set<TLMessageProcessor> messageProcessors) {
            this.consumerRecord = consumerRecord;
            this.messageProcessors = messageProcessors;
        }

        public Void call() {
            offsetTracker.setHandlers(consumerRecord, messageProcessors);
            offsetTracker.postMessageProcessing(consumerRecord);
            return null;
        }
    }

}