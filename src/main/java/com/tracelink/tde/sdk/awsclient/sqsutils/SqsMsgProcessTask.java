package com.tracelink.tde.sdk.awsclient.sqsutils;

import com.tracelink.dnp.utils.functional.Try;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.Message;

import java.util.concurrent.BlockingQueue;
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

    /**
     * Constructor for message process
     * @param message - message to process
     * @param toProcessQueue - blocking queue to store messages that need to process
     * @param toDeleteQueue  - blocking queue to store messages that need to delete
     * @param processFunction - function to process the message
     * @param metrics  - metrics
     */
    public SqsMsgProcessTask(Message message, BlockingQueue<Message> toProcessQueue,
                             BlockingQueue<Message> toDeleteQueue,
                             Function<Message, Try<Void>> processFunction,
                             SQSSubscriberIml.SQSSubscriberMetrics metrics) {
        this.message = message;
        this.toProcessQueue = toProcessQueue;
        this.toDeleteQueue = toDeleteQueue;
        this.processFunction = processFunction;
        this.metrics = metrics;
    }

    @Override
    public void run() {
        processFunction.apply(message)
                .onSuccess(() -> {
                    logger.debug(format("message: %s has been successfully processed", message.messageId()));
                    // If successfully processed, put message to toDeleteQueue for deletion
                    toDeleteQueue.offer(message);
                    metrics.msgProcessed.incrementAndGet();
                })
                .onFailure(error -> {
                    logger.error(format("failed to process the message: %s", message.messageId()), error);
                    // TODO better handler to avoid infinitely process one message
                    //  if some unexpected errors happen
                    // If fail to delete, put into toDeleteQueue for further delete
                    toProcessQueue.offer(message);
                    metrics.msgProcessFailedTimes.incrementAndGet();
                });
    }
}
