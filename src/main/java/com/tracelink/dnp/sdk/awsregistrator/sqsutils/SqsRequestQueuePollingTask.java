package com.tracelink.dnp.sdk.awsregistrator.sqsutils;

import com.tracelink.dnp.api.context.SQSClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.TLThreadHelper;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import static java.lang.String.format;

/**
 * The task to poll messages from SQS
 */
public class SqsRequestQueuePollingTask {

    /**
     * Poller which polls the sqs queue and processes the message
     *
     * @param requestQueueRequest ReceiveMessageRequest
     * @param sqsClient           sqsClient
     * @param retryTimes          retryTimes
     * @param metrics             metrics
     * @param processFunction     process function
     * @param errorCounter        error counter
     * @param contextLogger       the logger
     * @return Completable
     */
    public static Completable pollAndProcess(ReceiveMessageRequest requestQueueRequest,
                                      SQSClient sqsClient, int retryTimes,
                                      SQSSubscriberIml.SQSSubscriberMetrics metrics,
                                      Function<Message, Try<Void>> processFunction,
                                      ConcurrentHashMap<String, Integer> errorCounter,
                                      ContextLogger contextLogger) {

        return Single.fromCallable(() -> sqsClient.getMessagesFromSQS(requestQueueRequest, retryTimes))
                       .flatMapCompletable(messages -> {
                           if (messages.size() == 0) {
                               contextLogger.debug("no msg received from this poll...");
                               return Completable.complete();
                           } else {
                               return Observable.fromIterable(messages)
                                              .doOnNext(ign -> metrics.msgPolled.incrementAndGet())
                                              .flatMapCompletable(msg -> processAndDeleteMessage(msg, processFunction,
                                                      retryTimes, errorCounter, metrics, requestQueueRequest,
                                                      sqsClient, contextLogger))
                                              // process every single message on a different thread to achieve
                                              // concurrency
                                              .subscribeOn(
                                                      Schedulers.from(TLThreadHelper.getThreadPoolExecutorService()))
                                              .observeOn(TLThreadHelper.getVertxEventLoopScheduler());
                           }
                       })
                       .doOnError(ex -> contextLogger.error("getting errors when polling sqs queue ", ex))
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
     * @param contextLogger       the logger
     * @return Completable
     */
    private static Completable processAndDeleteMessage(Message message,
                                                       Function<Message, Try<Void>> processFunction,
                                                       int retryTimes,
                                                       ConcurrentHashMap<String, Integer> errorCounter,
                                                       SQSSubscriberIml.SQSSubscriberMetrics metrics,
                                                       ReceiveMessageRequest requestQueueRequest,
                                                       SQSClient sqsClient,
                                                       ContextLogger contextLogger) {
        return processMessage(message, processFunction, retryTimes, errorCounter, metrics, contextLogger)
                       .andThen(Completable.defer(() -> deleteMessage(message, requestQueueRequest,
                               retryTimes, sqsClient, metrics, contextLogger)));
    }

    /**
     * The task to process message that retried from SQS
     *
     * @param message         message from the sqs to process
     * @param processFunction process function
     * @param retryTimes      retryTimes
     * @param errorCounter    error counter
     * @param metrics         metrics
     * @param contextLogger   the logger
     * @return Completable
     */
    private static Completable processMessage(Message message,
                                              Function<Message, Try<Void>> processFunction,
                                              int retryTimes,
                                              ConcurrentHashMap<String, Integer> errorCounter,
                                              SQSSubscriberIml.SQSSubscriberMetrics metrics,
                                              ContextLogger contextLogger) {
        return Single.just(message)
                       .flatMapCompletable(ign -> Completable.fromAction(() -> processFunction.apply(message)))
                       .doOnComplete(() -> {
                           contextLogger.debug(format("message: %s has been successfully processed",
                                   message.messageId()));
                           metrics.msgProcessed.incrementAndGet();
                       })
                       .doOnError(error -> contextLogger.error(format("failed to process the message: %s",
                               message.messageId()), error))
                       .doOnError(ign -> {
                           metrics.msgProcessFailedTimes.incrementAndGet();
                       })
                       .retry(retryTimes)
                       .doOnError(ign -> errorCounter.put(message.messageId(), retryTimes))
                       .doOnError(ex -> contextLogger.warn(format(
                               "Msg %s failed %d times, will give up retry and delete it...",
                               message.messageId(), retryTimes)))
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
     * @param contextLogger       the logger
     * @return Completable
     */
    private static Completable deleteMessage(Message message,
                                             ReceiveMessageRequest requestQueueRequest,
                                             int retryTimes,
                                             SQSClient sqsClient,
                                             SQSSubscriberIml.SQSSubscriberMetrics metrics,
                                             ContextLogger contextLogger) {
        return Single.just(message)
                       .doOnSuccess(ign -> contextLogger.debug(format("Delete message from SQS [%s]",
                               requestQueueRequest.queueUrl())))
                       .flatMapCompletable(ign -> Completable.fromAction(() -> sqsClient.deleteMessageFromSQS(
                               requestQueueRequest.queueUrl(), message.receiptHandle())))
                       .doOnComplete(() -> {
                           metrics.msgDeleted.incrementAndGet();
                           contextLogger.debug("successfully deleted the message: " + message.messageId());
                       })
                       .retry(retryTimes)
                       .doOnError(error -> {
                           contextLogger.error(format("failed to delete message %s from sqs",
                                   message.messageId()), error);
                           metrics.msgDeleteFailedTimes.incrementAndGet();
                       })
                       .onErrorComplete();
    }
}
