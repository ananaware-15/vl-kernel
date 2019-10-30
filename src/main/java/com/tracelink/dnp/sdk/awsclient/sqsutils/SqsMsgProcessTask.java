package com.tracelink.dnp.sdk.awsclient.sqsutils;

import com.tracelink.dnp.utils.functional.Try;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.Message;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import static java.lang.String.format;

/**
 * The task to process message that retried from SQS
 */
public class SqsMsgProcessTask implements Runnable {

    private static Logger logger = LoggerFactory.getLogger(SqsMsgProcessTask.class);
    private Message message;
    private BlockingQueue<Message> toProcessQueue;
    private BlockingQueue<Message> toDeleteQueue;
    private Function<Message, Try<Void>> processFunction;
    private SQSSubscriberIml.SQSSubscriberMetrics metrics;
    private ConcurrentHashMap<String, Integer> errorCounter;
    private int retryTimes;

    /**
     * Constructor for message process
     * @param message - message to process
     * @param toProcessQueue - blocking queue to store messages that need to process
     * @param toDeleteQueue  - blocking queue to store messages that need to delete
     * @param processFunction - function to process the message
     * @param metrics  - metrics
     * @param errorCounter - Number of times processing failed
     * @param retryTimes - Number of retries
     */
    public SqsMsgProcessTask(Message message, BlockingQueue<Message> toProcessQueue,
                             BlockingQueue<Message> toDeleteQueue,
                             Function<Message, Try<Void>> processFunction,
                             SQSSubscriberIml.SQSSubscriberMetrics metrics,
                             ConcurrentHashMap errorCounter, int retryTimes) {
        this.message = message;
        this.toProcessQueue = toProcessQueue;
        this.toDeleteQueue = toDeleteQueue;
        this.processFunction = processFunction;
        this.metrics = metrics;
        this.errorCounter = errorCounter;
        this.retryTimes = retryTimes;
    }

    @Override
    public void run() {
        logger.debug("Processing Message on: " + Thread.currentThread().getName());
        processFunction.apply(message)
                .onSuccess(() -> {
                    logger.debug(format("message: %s has been successfully processed", message.messageId()));
                    // If successfully processed, put message to toDeleteQueue for deletion
                    toDeleteQueue.offer(message);
                    metrics.msgProcessed.incrementAndGet();
                })
                .onFailure(error -> {
                    logger.error(format("failed to process the message: %s", message.messageId()), error);
                    metrics.msgProcessFailedTimes.incrementAndGet();
                    int failedTimes = errorCounter.getOrDefault(message.messageId(), 0);
                    if (failedTimes > retryTimes) {
                        // If failed process times more than retryTimes,
                        // put message to toDeleteQueue for deletion to avoid infinitely process this message
                        toDeleteQueue.offer(message);
                        errorCounter.remove(message.messageId());
                        logger.warn(format("Msg %s failed %d times, will give up retry and delete it...",
                                message.messageId(), failedTimes));
                    } else {
                        // If failed to process no more than retryTimes,
                        // put into toProcessQueue for further process
                        toProcessQueue.offer(message);
                        errorCounter.put(message.messageId(), failedTimes + 1);
                        logger.info(format("Msg %s failed %d times, will retry process...",
                                message.messageId(), failedTimes));
                    }

                });
    }
}
