package com.tracelink.dnp.sdk.awsclient.sqsutils;

import com.tracelink.dnp.api.context.SQSClient;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import static java.lang.String.format;

/**
 * The task to poll messages from SQS
 */
public class SqsRequestQueuePollingTask {
    private static Logger logger = LoggerFactory.getLogger(SqsRequestQueuePollingTask.class);

    /**
     * Poller which polls the sqs queue and processes the message
     *
     * @param requestQueueRequest ReceiveMessageRequest
     * @param sqsClient           sqsClient
     * @param retryTimes          retryTimes
     * @param metrics             metrics
     * @param processFunction     process function
     * @param errorCounter        error counter
     * @return Completable
     */
    public static Completable pollAndProcess(ReceiveMessageRequest requestQueueRequest,
                                      SQSClient sqsClient, int retryTimes,
                                      SQSSubscriberIml.SQSSubscriberMetrics metrics,
                                      Function<Message, Try<Void>> processFunction,
                                      ConcurrentHashMap<String, Integer> errorCounter) {

        return Single.fromCallable(() -> sqsClient.getMessagesFromSQS(requestQueueRequest, retryTimes))
                       .flatMapCompletable(messages -> {
                           if (messages.size() == 0) {
                               logger.debug("no msg received from this poll... Polling on thread: "
                                                    + Thread.currentThread().getName());
                               return Completable.complete();
                           } else {
                               return Observable.fromIterable(messages)
                                              .doOnNext(ign -> metrics.msgPolled.incrementAndGet())
                                              .flatMapCompletable(msg -> processAndDeleteMessage(msg, processFunction,
                                                      retryTimes, errorCounter, metrics, requestQueueRequest,
                                                      sqsClient))
                                              // process every single message on a different thread to achieve
                                              // concurrency
                                              .subscribeOn(Schedulers.from(ThreadHelper.getExecutorService()));
                           }
                       })
                       .doOnError(ex -> logger.error("getting errors when polling sqs queue ", ex))
                       .onErrorComplete();
    }

    /**
     * Helper method to process a message and then delete the same message once it's done being processed
     *
     * @param message             message from the sqs to process
     * @param processFunction     process function
     * @param retryTimes          retryTimes
     * @param errorCounter        error counter
     * @param metrics             metrics
     * @param requestQueueRequest request queue
     * @param sqsClient           SqsClient
     * @return Completable
     */
    private static Completable processAndDeleteMessage(Message message,
                                                       Function<Message, Try<Void>> processFunction,
                                                       int retryTimes,
                                                       ConcurrentHashMap<String, Integer> errorCounter,
                                                       SQSSubscriberIml.SQSSubscriberMetrics metrics,
                                                       ReceiveMessageRequest requestQueueRequest,
                                                       SQSClient sqsClient) {
        return processMessage(message, processFunction, retryTimes, errorCounter, metrics)
                       .andThen(Completable.defer(() -> deleteMessage(message, requestQueueRequest,
                               retryTimes, sqsClient, metrics)));
    }

    /**
     * The task to process message that retried from SQS
     *
     * @param message         message from the sqs to process
     * @param processFunction process function
     * @param retryTimes      retryTimes
     * @param errorCounter    error counter
     * @param metrics         metrics
     * @return Completable
     */
    private static Completable processMessage(Message message,
                                              Function<Message, Try<Void>> processFunction,
                                              int retryTimes,
                                              ConcurrentHashMap<String, Integer> errorCounter,
                                              SQSSubscriberIml.SQSSubscriberMetrics metrics) {
        logger.debug("Processing message on: " + Thread.currentThread().getName());
        return Single.just(message)
                       .flatMap(ign -> processFunction.apply(message)
                                               .map(Single::just)
                                               .getOrElseGet(Single::error))
                       .doOnSuccess(ign -> {
                           logger.debug(format("message: %s has been successfully processed", message.messageId()));
                           metrics.msgProcessed.incrementAndGet();
                       })
                       .doOnError(error -> logger.error(format("failed to process the message: %s",
                               message.messageId()), error))
                       .doOnError(ign -> {
                           metrics.msgProcessFailedTimes.incrementAndGet();
                       })
                       .retry(retryTimes)
                       .doOnError(ign -> errorCounter.put(message.messageId(), retryTimes))
                       .doOnError(ex -> logger.warn(format(
                               "Msg %s failed %d times, will give up retry and delete it...",
                               message.messageId(), retryTimes)))
                       .ignoreElement()
                       .onErrorComplete();
    }


    /**
     * The task to delete message that was just processed
     *
     * @param message             message from the sqs to delete
     * @param requestQueueRequest ReceiveMessageRequest
     * @param retryTimes          retry times
     * @param sqsClient           SqsClient
     * @param metrics             metrics
     * @return Completable
     */
    private static Completable deleteMessage(Message message,
                                             ReceiveMessageRequest requestQueueRequest,
                                             int retryTimes,
                                             SQSClient sqsClient,
                                             SQSSubscriberIml.SQSSubscriberMetrics metrics) {
        logger.debug("Deleting message on: " + Thread.currentThread().getName());
        return Single.just(message)
                       .doOnSuccess(ign -> logger.debug(format("Delete message from SQS [%s]",
                               requestQueueRequest.queueUrl())))
                       .flatMapCompletable(ign -> Completable.fromAction(() -> sqsClient.deleteMessageFromSQS(
                               requestQueueRequest.queueUrl(), message.receiptHandle())))
                       .doOnComplete(() -> {
                           metrics.msgDeleted.incrementAndGet();
                           logger.debug("successfully deleted the message: " + message.messageId());
                       })
                       .retry(retryTimes)
                       .doOnError(error -> {
                           logger.error(format("failed to delete message %s from sqs", message.messageId()), error);
                           metrics.msgDeleteFailedTimes.incrementAndGet();
                       })
                       .onErrorComplete();
    }
}
