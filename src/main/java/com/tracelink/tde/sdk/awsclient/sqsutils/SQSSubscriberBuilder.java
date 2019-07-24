//package com.tracelink.tde.sdk.awsclient.sqsutils;
//
//import com.tracelink.dnp.utils.functional.Try;
//import com.tracelink.tde.api.context.SQSClient;
//import software.amazon.awssdk.services.sqs.model.Message;
//
//import java.util.Objects;
//import java.util.function.Function;
//
///**
// * The builder to create a SQSSubscriberIml instance
// */
//public class SQSSubscriberBuilder {
//    protected SQSClient sqsClient;
//    protected Function<Message, Try<Void>> processFunction;
//    protected int sqsPollIntervalSecondInSeconds = 10;
//    protected int retryTimes = 3;
//    protected String requestQueueUrl;
//    protected String requestQueueName;
//
//    /**
//     * The constructor for SQSSubscriberBuilder
//     * @param sqsClient         - SQS client
//     * @param processFunction   - The process function that will be used to process message
//     */
//    public SQSSubscriberBuilder(SQSClient sqsClient, Function<Message, Try<Void>> processFunction) {
//        Objects.requireNonNull(processFunction, "processFunction is null");
//        Objects.requireNonNull(sqsClient, "sqsClient is null");
//        this.sqsClient = sqsClient;
//        this.processFunction = processFunction;
//    }
//
//    public SQSSubscriberBuilder withSqsClient(SQSClient sqsClient) {
//        this.sqsClient = sqsClient;
//        return this;
//    }
//
//    public SQSSubscriberBuilder withProcessFunction(Function<Message, Try<Void>> processFunction) {
//        this.processFunction = processFunction;
//        return this;
//    }
//
//    public SQSSubscriberBuilder withSqsPollIntervalSecondInSeconds(int sqsPollIntervalSecondInSeconds) {
//        this.sqsPollIntervalSecondInSeconds = sqsPollIntervalSecondInSeconds;
//        return this;
//    }
//
//    public SQSSubscriberBuilder withRetryTimes(int retryTimes) {
//        this.retryTimes = retryTimes;
//        return this;
//    }
//
//    public SQSSubscriberBuilder withRequestQueueUrl(String requestQueueUrl) {
//        this.requestQueueUrl = requestQueueUrl;
//        return this;
//    }
//
//    public SQSSubscriberBuilder withRequestQueueName(String requestQueueName) {
//        this.requestQueueName = requestQueueName;
//        return this;
//    }
//
//    public SQSSubscriberIml build() {
//        return new SQSSubscriberIml(this);
//    }
//}