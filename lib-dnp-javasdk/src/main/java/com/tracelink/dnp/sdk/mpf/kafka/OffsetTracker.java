package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

public class OffsetTracker {

    private final LinkedMap<KafkaConsumerRecord<String, String>, MessageTracker> tracker = new LinkedMap<>();
    private KafkaConsumerRecord<String, String> commitPointer;
    private final Lock lock =  new ReentrantLock();
    private final MPFKafkaConsumer kafkaConsumer;
    private final int batchMaxSize;
    private int batchSizeCounter = 0;
    private final ContextLogger contextLogger;

    /**
     * Constructor for OffsetTracker
     *
     * @param kafkaConsumer MPFKafkaConsumer
     * @param batchMaxSize number of messages getting send preCommitHook methods across all handlers
     * @param batchMaxIntervalMs interval for processing batch of messages in milliseconds
     * @param contextLogger ContextLogger
     */
    public OffsetTracker(MPFKafkaConsumer kafkaConsumer, int batchMaxSize, int batchMaxIntervalMs,
                         ContextLogger contextLogger) {
        this.kafkaConsumer = kafkaConsumer;
        this.batchMaxSize = batchMaxSize;
        this.contextLogger = contextLogger;
        var commitRecordsTask = new TimerTask() {
            @Override
            public void run() {
                executePreCommitHookAndCommitRecords();
            }
        };
        new Timer().schedule(commitRecordsTask, batchMaxIntervalMs, batchMaxIntervalMs);
    }

    /**
     * Append record to the tracker
     *
     * @param consumerRecord kafka consumer record
     * @param messageProcessingIdTypePair message processing id and message type
     */
    public void appendRecord(KafkaConsumerRecord<String, String> consumerRecord,
                             Pair<String, String> messageProcessingIdTypePair) {
        contextLogger.info("MPF_BATCH: Append record to tracker" + messageProcessingIdTypePair.toString());
        tracker.computeIfAbsent(consumerRecord, name -> new MessageTracker(messageProcessingIdTypePair));

    }

    /**
     * Mapping for record and handlers
     *
     * @param consumerRecord consumer record
     * @param messageProcessors message handlers for this record
     */
    public void setHandlers(KafkaConsumerRecord<String, String> consumerRecord,
                            Set<TLMessageProcessor> messageProcessors) {
        contextLogger.info("MPF_BATCH: Set handlers:" + messageProcessors.stream()
                .map(TLMessageProcessor::getFQN).collect(Collectors.joining(",")));
        tracker.get(consumerRecord).setHandlers(messageProcessors);
        tracker.get(consumerRecord).setPendingHandlerCounter(messageProcessors.size());
    }

    /**
     * Execute the following after processMessage in the handlers of a message has been executed:
     * 1. Set the counter to zero
     * 2. Check if the record is eligible for commit i.e. all records prior to this are eligible for commit
     * 3. Check if the record after to this is eligible for commit and if it does move the commit pointer there AND
     *    recursively checking for the same for subsequent records.
     *
     * @param consumerRecord the record whose handler was just called on
     */
    public void postMessageProcessing(KafkaConsumerRecord<String, String> consumerRecord) {
        contextLogger.info("MPF_BATCH: Post processing message for:"
                + tracker.get(consumerRecord).getMessageProcessingIdTypePair().toString());
        tracker.get(consumerRecord).setPendingHandlerCounter(0);
        if ((tracker.previousKey(consumerRecord) == null && commitPointer == null)
                || (tracker.previousKey(consumerRecord).equals(commitPointer))) {
            moveCommitPointer(consumerRecord);
        }
        if (batchSizeCounter >= batchMaxSize) {
            executePreCommitHookAndCommitRecords();
        }
    }

    /**
     * Iterate through eligible records up until the batchMaxSize or the commitPointer, whichever comes first,
     * and build a map of handlers and their messages and a list of records to be committed, and then:
     * 1. Execute preCommitHook(s) across handlers
     * 2. Commit records through MPFKafkaConsumer
     *
     */
    private void executePreCommitHookAndCommitRecords() {
        if (tracker.size() == 0) {
            contextLogger.info(String.format("MPF_BATCH: Tracker size %d", tracker.size()));
            return;
        }
        try {
            if (lock.tryLock()) {
                contextLogger.info(String.format("MPF_BATCH: Execute commit for %d messages starting from %s",
                        batchSizeCounter,
                        tracker.get(tracker.firstKey()).getMessageProcessingIdTypePair()));
                var messageHandlers = new HashMap<TLMessageProcessor, List<Pair<String, String>>>();
                var consumerRecords = new ArrayList<KafkaConsumerRecord<String, String>>();
                var currentMessage = tracker.firstKey();
                var commitCounter = 0;
                while (commitCounter < batchMaxSize) {
                    var messageProcessingIdTypePair = tracker.get(currentMessage).getMessageProcessingIdTypePair();
                    tracker.get(currentMessage).getHandlers().forEach(handler -> {
                        messageHandlers.putIfAbsent(handler, new ArrayList<>());
                        messageHandlers.get(handler).add(messageProcessingIdTypePair);
                    });
                    consumerRecords.add(currentMessage);

                    contextLogger.info("MPF_BATCH: commitPointer:" + commitPointer.toString() + "; "
                            + "currentMessage:" + currentMessage.toString());
                    contextLogger.info("MPF_BATCH: commitPointer == currentMessage value:"
                            + Boolean.toString(currentMessage == commitPointer));
                    contextLogger.info("MPF_BATCH: commitPointer equals currentMessage value:"
                            + currentMessage.equals(commitPointer));
                    if (currentMessage == commitPointer) {
                        tracker.remove(currentMessage);
                        commitPointer = null;
                        batchSizeCounter--;
                        break;
                    } else {
                        var prevMessage = currentMessage;
                        currentMessage = tracker.nextKey(currentMessage);
                        tracker.remove(prevMessage);
                        batchSizeCounter--;
                    }
                    commitCounter++;
                }

                messageHandlers.forEach((handler, messageIdTypePairs) -> {
                    contextLogger.info("MPF_BATCH: Executing preCommitHook for" + handler.getFQN());
                    handler.preCommitHook(contextLogger, messageIdTypePairs);
                })  ;
                kafkaConsumer.consumerCommit(consumerRecords);

                if (batchSizeCounter >= batchMaxSize) {
                    executePreCommitHookAndCommitRecords();
                }
            }
        } catch (Exception e) {
            contextLogger.error(e.getMessage(), e);
        } finally {
            lock.unlock();
        }
    }

    private void moveCommitPointer(KafkaConsumerRecord<String, String> consumerRecord) {
        if (tracker.get(consumerRecord).getPendingHandlerCounter() == 0) {
            commitPointer = consumerRecord;
            batchSizeCounter++;
            if (tracker.nextKey(consumerRecord) != null) {
                moveCommitPointer(tracker.nextKey(consumerRecord));
            }
        }
    }

    protected KafkaConsumerRecord<String, String> getCommitPointer() {
        return commitPointer;
    }

    protected int getBatchSizeCounter() {
        return batchSizeCounter;
    }
}
