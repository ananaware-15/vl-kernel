package com.tracelink.dnp.sdk.awsclient.sqsutils;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.context.SQSClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.Message;

import java.util.concurrent.BlockingQueue;

import static java.lang.String.format;

/**
 * The task to delete messages from SQS
 */
public class SqsDeleteTask implements Runnable {
    private static Logger logger = LoggerFactory.getLogger(SqsDeleteTask.class);
    private final String requestQueueUrl;
    private final Message message;
    private SQSClient sqsClient;
    private BlockingQueue<Message> toDeleteQueue;
    private SQSSubscriberIml.SQSSubscriberMetrics metrics;


    /**
     * Constructor for SqsDeleteTask
     * @param requestQueueUrl - queue url
     * @param message   - message from the sqs
     * @param sqsClient - sqs client
     * @param toDeleteQueue - blocking queue to store msgs that need to be deleted
     * @param metrics - metrics
     */
    public SqsDeleteTask(String requestQueueUrl, Message message,
                         SQSClient sqsClient, BlockingQueue toDeleteQueue,
                         SQSSubscriberIml.SQSSubscriberMetrics metrics) {
        this.requestQueueUrl = requestQueueUrl;
        this.message = message;
        this.sqsClient = sqsClient;
        this.toDeleteQueue = toDeleteQueue;
        this.metrics = metrics;
    }

    @Override
    public void run() {
        logger.debug(format("Delete message from SQS [%s]", requestQueueUrl));
        Try.run(() -> sqsClient.deleteMessageFromSQS(requestQueueUrl, message.receiptHandle()))
                .onSuccess(() -> {
                    metrics.msgDeleted.incrementAndGet();
                    logger.debug(format("successfully deleted the message: ", message.messageId()));
                })
                .onFailure(error -> {
                    logger.error(format("failed to delete message %s from sqs", message.messageId()), error);
                    metrics.msgDeleteFailedTimes.incrementAndGet();
                    // TODO better handler to avoid infinitely delete for one message
                    //  if some unexpected errors
                    // If fail to delete, put into toDeleteQueue for further delete
                    toDeleteQueue.offer(message);
                });
    }
}
