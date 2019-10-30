package com.tracelink.dnp.sdk.awsclient.sqsutils;

import com.tracelink.dnp.api.context.SQSClient;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * The task to poll messages from SQS
 */
public class SqsRequestQueuePollingTask implements Runnable {
    private static Logger logger = LoggerFactory.getLogger(SqsRequestQueuePollingTask.class);
    private final ReceiveMessageRequest requestQueueRequest;
    private final SQSClient sqsClient;
    private final int retryTimes;
    private final Function<Message, Try<Void>> processFunction;
    private final ConcurrentHashMap<String, Integer> errorCounter;
    private BlockingQueue toProcessQueue;
    private SQSSubscriberIml.SQSSubscriberMetrics metrics;

    /**
     * Constructor for SqsRequestQueuePollingTask
     *
     * @param requestQueueRequest - ReceiveMessageRequest
     * @param sqsClient           - sqsClient
     * @param retryTimes          - retryTimes
     * @param metrics             - metrics
     * @param processFunction     process function
     * @param errorCounter        error counter
     */
    public SqsRequestQueuePollingTask(ReceiveMessageRequest requestQueueRequest,
                                      SQSClient sqsClient, int retryTimes,
                                      SQSSubscriberIml.SQSSubscriberMetrics metrics,
                                      Function<Message, Try<Void>> processFunction,
                                      ConcurrentHashMap<String, Integer> errorCounter) {
        this.requestQueueRequest = requestQueueRequest;
        this.sqsClient = sqsClient;
        this.retryTimes = retryTimes;
        this.metrics = metrics;
        this.processFunction = processFunction;
        this.errorCounter = errorCounter;
    }

    @Override
    public void run() {
        Try.ofNullable(sqsClient.getMessagesFromSQS(requestQueueRequest, retryTimes))
                .onFailure(error -> {
                    logger.error("getting errors when polling queue", error);
                })
                .onSuccess(messages -> {
                    if (messages.size() == 0) {
                        logger.debug("Polling for message on: " + Thread.currentThread().getName());
                        logger.debug("no msg received from this poll...");
                        return;
                    }
                    messages.forEach(message -> {
                        metrics.msgPolled.incrementAndGet();
                        // for each polled message, put into a queue for process

                        processMessage(message).blockingGet();
                        deleteMessage(message).blockingGet();
                    });
                });
    }

    private Completable processMessage(Message message) {
        logger.debug("Processing message on: " + Thread.currentThread().getName());
        return Completable.fromAction(() -> new SqsMsgProcessTask(
                message, processFunction, metrics, errorCounter, retryTimes).run())
                .doOnComplete(() -> logger.debug("Processed message successfully"))
                .doOnError(ex -> logger.error("Failed to process message: " + ex.getMessage()));
    }

    private Completable deleteMessage(Message message) {
        logger.debug("Deleting message on: " + Thread.currentThread().getName());
        return Completable.fromAction(() -> new SqsDeleteTask(this.requestQueueRequest.queueUrl(),
                message, sqsClient, metrics).run())
                .doOnComplete(() -> logger.debug("Deleted message successfully"))
                .doOnError(ex -> logger.error("Failed to delete message: " + ex.getMessage()));
    }
}
