package com.tracelink.dnp.sdk.awsclient.sqsutils;

import com.google.common.base.Strings;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.configuration.SQSSubscriberConfiguration;
import com.tracelink.dnp.api.context.SQSClient;
import com.tracelink.dnp.api.context.SQSSubscriber;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * A general implementation to subscribe a SQS, including
 *  1) constantly poll message from SQS (poll interval can be controlled by parameters)
 *  2) process the polled message with the given function that provided by users
 *  3) delete message from SQS once it successfully processed
 *  4) will retry process/delete if exceptions happens
 */
public class SQSSubscriberIml implements SQSSubscriber, Runnable {

    private static Logger logger = LoggerFactory.getLogger(SQSSubscriberIml.class);
    private static final int MAX_MSG_ALLOWED_IN_JAVA_QUEUE = 1000;
    private BlockingQueue<Message> toProcessQueue;
    private BlockingQueue<Message> toDeleteQueue;
    private BlockingQueue<Message> toRequeueQueue;
    private ConcurrentHashMap<String, Integer> errorCounter;
    private SQSClient sqsClient;
    private Function<Message, Try<Void>> processFunction;
    private int sqsPollIntervalSecondInSeconds;
    private int retryTimes;
    private String requestQueueUrl;
    private String requestQueueName;
    private volatile boolean toStop = false;
    // Todo to use some metrics library once we have,
    //  for now just use some AtomicLongs
    private SQSSubscriberMetrics metrics;
    private int numberOfMessages;


    public SQSSubscriberIml(SQSClient sqsClient) {
        this.sqsClient = sqsClient;
    }

    /**
     * Init the SQSSubscriber
     */
    public void init() {
        Objects.requireNonNull(processFunction, "processFunction is null");
        Objects.requireNonNull(sqsClient, "sqsClient is null");
        toProcessQueue = new LinkedBlockingQueue<>();
        toDeleteQueue = new LinkedBlockingQueue<>();
        toRequeueQueue = new LinkedBlockingQueue<>();
        errorCounter = new ConcurrentHashMap<>();
        if (Strings.isNullOrEmpty(requestQueueUrl)) {
            requestQueueUrl = sqsClient.getQueueUrl(requestQueueName, 3);
        }
        metrics = new SQSSubscriberMetrics();
    }

    /**
     * Start Subscribing message
     * @param configuration - SQSSubscriberConfiguration
     */
    @Override
    public void startSubscribe(SQSSubscriberConfiguration configuration) {
        // TODO to start a new Subscriber, should drain the current messages
        this.processFunction = configuration.getProcessFunction();
        this.sqsPollIntervalSecondInSeconds = configuration.getSqsPollIntervalSecondInSeconds();
        this.retryTimes = configuration.getRetryTimes();
        this.requestQueueUrl = configuration.getRequestQueueUrl();
        this.requestQueueName = configuration.getRequestQueueName();
        if (Strings.isNullOrEmpty(requestQueueUrl) && Strings.isNullOrEmpty(requestQueueName)) {
            throw new NullPointerException("queue name and queue url is empty, at least provide one");
        }
        init();
        ThreadHelper.submit(this);
    }

    /**
     * The stop Criteria
     * @return - should stop or not
     */
    public boolean stopCriteriaReached() {
        return toStop || toProcessQueue.size() >=  MAX_MSG_ALLOWED_IN_JAVA_QUEUE
                || toDeleteQueue.size() >=  MAX_MSG_ALLOWED_IN_JAVA_QUEUE
                || toRequeueQueue.size() >=  MAX_MSG_ALLOWED_IN_JAVA_QUEUE;
    }

    @Override
    public void stop() {
        toStop = true;
    }

    /**
     * Get metrics for Subscriber
     * @return metrics
     */
    public SQSSubscriberMetrics getMetrics() {
        return metrics;
    }

    @Override
    public void run() {
        SqsRequestQueuePollingTask pollingTask = getPollingTask();
        while (!stopCriteriaReached()) {
            Try.run(() -> {
                pollingTask.run();
                while (!toProcessQueue.isEmpty() && numberOfMessages < 20) {
                    Single.fromCallable(() -> toProcessQueue.poll())
                            .flatMapCompletable(message -> Completable.fromAction(() -> new SqsMsgProcessTask(
                            message, toProcessQueue, toDeleteQueue, processFunction, metrics,
                            errorCounter, retryTimes).run()))
                            .subscribeOn(Schedulers.from(ThreadHelper.getExecutorService()))
                            .doOnComplete(() -> logger.debug("Processed message successfully"))
                            .doOnComplete(() -> numberOfMessages++)
                            .doOnError(ex -> logger.error("Failed to process message: " + ex.getMessage()))
                            .blockingGet();

                }
                logger.debug("SQSSubscriber: Done processing 20 messages on: " + Thread.currentThread().getName());

                while (!toDeleteQueue.isEmpty() && numberOfMessages > 10) {
                    Single.fromCallable(() -> toProcessQueue.poll())
                    .flatMapCompletable(message -> Completable.fromAction(() -> new SqsDeleteTask(requestQueueUrl, message,
                            sqsClient, toDeleteQueue, metrics).run()))
                            .subscribeOn(Schedulers.from(ThreadHelper.getExecutorService()))
                            .doOnComplete(() -> logger.debug("Deleted message successfully"))
                            .doOnComplete(() -> numberOfMessages--)
                            .doOnError(ex -> logger.error("Failed to delete message: " + ex.getMessage()))
                            .blockingGet();
                }

                logger.debug("SQSSubscriber: Done deleting 10 messages");
            });

        }
    }

    private SqsRequestQueuePollingTask getPollingTask() {
        ReceiveMessageRequest requestQueueRequest =
                ReceiveMessageRequest.builder()
                        .queueUrl(requestQueueUrl)
                        .waitTimeSeconds(sqsPollIntervalSecondInSeconds)
                        .maxNumberOfMessages(10).build();

        return new SqsRequestQueuePollingTask(requestQueueRequest, sqsClient,
                retryTimes, toProcessQueue, metrics);
    }

    public static class SQSSubscriberMetrics {
        public AtomicLong msgPolled;
        public AtomicLong msgProcessed;
        public AtomicLong msgProcessFailedTimes;
        public AtomicLong msgDeleted;
        public AtomicLong msgDeleteFailedTimes;

        /**
         * Constructor of SQSSubscriberMetrics
         */
        public SQSSubscriberMetrics() {
            this.msgPolled = new AtomicLong(0);
            this.msgProcessed = new AtomicLong(0);
            this.msgProcessFailedTimes = new AtomicLong(0);
            this.msgDeleted = new AtomicLong(0);
            this.msgDeleteFailedTimes = new AtomicLong(0);
        }
    }
}
