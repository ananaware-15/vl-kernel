package com.tracelink.dnp.sdk.awsclient.sqsutils;

import com.google.common.base.Strings;
import com.tracelink.dnp.api.configuration.SQSSubscriberConfiguration;
import com.tracelink.dnp.api.context.SQSClient;
import com.tracelink.dnp.api.context.SQSSubscriber;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * A general implementation to subscribe a SQS, including
 * 1) constantly poll message from SQS (poll interval can be controlled by parameters)
 * 2) process the polled message with the given function that provided by users
 * 3) delete message from SQS once it successfully processed
 * 4) will retry process/delete if exceptions happens
 */
public class SQSSubscriberIml implements SQSSubscriber, Runnable {

    private static final int MAX_MSG_ALLOWED_IN_JAVA_QUEUE = 1000;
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
    private Disposable poller;
    private ContextLogger contextLogger;
    private ModuleContext moduleContext;


    /**
     * Constructor for SQSSubscriberIml class
     * @param sqsClient sqsClient
     * @param contextLogger logger instance
     * @param moduleContext moduleContext
     */
    public SQSSubscriberIml(SQSClient sqsClient, ContextLogger contextLogger, ModuleContext moduleContext) {
        this.sqsClient = sqsClient;
        this.contextLogger = contextLogger;
        this.moduleContext = moduleContext;
    }

    /**
     * Init the SQSSubscriber
     */
    public void init() {
        Objects.requireNonNull(processFunction, "processFunction is null");
        Objects.requireNonNull(sqsClient, "sqsClient is null");
        errorCounter = new ConcurrentHashMap<>();
        if (Strings.isNullOrEmpty(requestQueueUrl)) {
            requestQueueUrl = sqsClient.getQueueUrl(requestQueueName, 3);
        }
        metrics = new SQSSubscriberMetrics();
    }

    /**
     * Start Subscribing message
     *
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

        Completable.fromRunnable(this)
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    /**
     * The stop Criteria
     *
     * @return - should stop or not
     */
    public boolean stopCriteriaReached() {
        return toStop;
    }

    @Override
    public void stop() {
        toStop = true;
    }

    /**
     * Get metrics for Subscriber
     *
     * @return metrics
     */
    public SQSSubscriberMetrics getMetrics() {
        return metrics;
    }

    @Override
    public void run() {
        ReceiveMessageRequest requestQueueRequest = constructRequestQueue();
        while (!stopCriteriaReached()) {
            {
                if (requestQueueRequest == null) {
                    requestQueueRequest = constructRequestQueue();
                }
            }
            /*
                A Poller gets created and subscribed
                The Poller polls the sqs queue and processes the message one by one

                If the Poller throws an exception, the exception will be logged and the Poller will be resubscribed
                As long as the toStop flag is not set, the Poller will keep on polling on the queue

                TODO work on cleaning the metrics and making it helpful for debugging and triaging
             */
            poller = SqsRequestQueuePollingTask.pollAndProcess(
                    requestQueueRequest,
                    this.sqsClient,
                    this.retryTimes,
                    this.metrics,
                    this.processFunction,
                    this.errorCounter,
                    this.moduleContext,
                    this.contextLogger)
                             .subscribe();
        }
        poller.dispose();
    }

    private ReceiveMessageRequest constructRequestQueue() {
        contextLogger.debug("Constructing request queue object for: " + requestQueueUrl);
        return ReceiveMessageRequest.builder()
                       .queueUrl(requestQueueUrl)
                       .waitTimeSeconds(sqsPollIntervalSecondInSeconds)
                       .maxNumberOfMessages(10).build();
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
