package com.tracelink.dnp.sdk.mpf.kafka;

import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import java.util.List;

public interface TLKafkaConsumer {

    /**
     * The method to initialize the MPFConsumer
     *
     * @return Completable
     */
    Completable init();

    /**
     * The method to start poll.
     * <p>
     * If the app is running locally or the app has finished starting up, start the polling immediately.
     * Otherwise, they will be started when the app is resumed after deployment is complete.
     *
     * @param isAppStarted True if the app is finished starting up, otherwise false.
     * @return Completable
     */
    Completable startPoll(boolean isAppStarted);

    /**
     * The method to stop poll.
     *
     * @return Completable
     */
    Completable stopPoll();

    /**
     * Checks whether polling is shutting down for this MPFConsumer.
     *
     * @return true if shutting down, false otherwise.
     */
    boolean isShuttingDown();

    /**
     * Pauses message consumption until resumed with resumeMessageConsumption.
     *
     * @return Completable
     */
    Completable pauseMessageConsumption();

    /**
     * Allows message consumption to resume.
     * <p>
     * If the Kafka consumer has not been created yet, creates it and the producer.
     * This is to avoid processing messages before the app's modules are finished starting up.
     * <p>
     * If the consumer does exist, manually finds the offset of the last committed message and seeks back to it.
     * This prevents skipped messages after resuming.
     *
     * @return Completable
     */
    Completable resumeMessageConsumption();

    /**
     * Checks if message consumption for any partitions of this consumer is paused when a message is not being processed
     *
     * @return True if any of this consumer's topic partitions are paused and there is no message being processed.
     */
    Single<Boolean> isMessageConsumptionPaused();

    /**
     * Checks if message consumption should be paused for back pressure if batch processing is enabled.
     *
     * @return True if a batch processing consumer should be paused for backPressure. False otherwise
     */
    boolean isMessageConsumptionPausedForBackPressure();

    /**
     * Processes messages polled from sqs
     *
     * @param mpfSqsMessages message details to send
     * @return Completable
     */
    Single<List<KafkaConsumerRecord<String, String>>> processSqsMessages(
            List<KafkaConsumerRecord<String, String>> mpfSqsMessages);

}
