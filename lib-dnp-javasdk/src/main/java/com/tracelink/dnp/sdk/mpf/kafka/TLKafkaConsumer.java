package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Completable;
import io.reactivex.Single;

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
     * Update the ModuleContext and ContextLogger for the consumer and its underlying MPFController.
     *
     * @param moduleContext ModuleContext to update with
     */
    void updateModuleContextAndLogger(ModuleContext moduleContext);
}
