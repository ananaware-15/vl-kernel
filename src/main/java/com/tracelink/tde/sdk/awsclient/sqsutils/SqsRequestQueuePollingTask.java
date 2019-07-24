package com.tracelink.tde.sdk.awsclient.sqsutils;

import com.tracelink.tde.api.context.SQSClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.concurrent.BlockingQueue;

/**
 * The task to poll messages from SQS
 */
public class SqsRequestQueuePollingTask implements Runnable {
    private static Logger logger = LoggerFactory.getLogger(SqsRequestQueuePollingTask.class);
    private final ReceiveMessageRequest requestQueueRequest;
    private final SQSClient sqsClient;
    private final int retryTimes;
    private BlockingQueue toProcessQueue;
    private SQSSubscriberIml.SQSSubscriberMetrics metrics;

    /**
     * Constructor for SqsRequestQueuePollingTask
     * @param requestQueueRequest - ReceiveMessageRequest
     * @param sqsClient - sqsClient
     * @param retryTimes - retryTimes
     * @param toProcessQueue - blocking queue to store msgs that need to be process
     * @param metrics - metrics
     */
    public SqsRequestQueuePollingTask(ReceiveMessageRequest requestQueueRequest,
                                      SQSClient sqsClient, int retryTimes,
                                      BlockingQueue toProcessQueue,
                                      SQSSubscriberIml.SQSSubscriberMetrics metrics) {
        this.requestQueueRequest = requestQueueRequest;
        this.sqsClient = sqsClient;
        this.retryTimes = retryTimes;
        this.toProcessQueue = toProcessQueue;
        this.metrics = metrics;
    }

    @Override
    public void run() {
        sqsClient.getMessagesFromSQS(requestQueueRequest, retryTimes)
                .forEach(message -> {
                    metrics.msgPolled.incrementAndGet();
                    // for each polled message, put into a queue for process
                    toProcessQueue.offer(message);
                });
    }
}
