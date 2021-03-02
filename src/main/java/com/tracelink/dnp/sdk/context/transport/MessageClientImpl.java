/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.messages.TLMessageTimerHeaderInfo;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerresponsev1.MessageServiceManagerCancelMessageTimerResponseV1;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerv1.MessageServiceManagerCancelMessageTimerV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;

import io.reactivex.Completable;
import io.vertx.reactivex.core.Vertx;

import org.apache.commons.lang3.NotImplementedException;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;

/**
 * The implementation class for non-rx message client
 */
public class MessageClientImpl extends MessageClientBase implements MessageClient {

    public MessageClientImpl(ContextLogger logger, HeadersInternalRequestHeaderV2 header,
                             ModuleContext moduleContext, Vertx vertx) {
        super(logger, header, moduleContext, vertx);
    }

    /**
     * Cannot be called from message handlers.
     * Publish a fact message to the current environment.
     *
     * @param messageType Message Type of payload
     * @param payload     Payload to publish
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> publishFact(String messageType, TLObject payload) {
        return Try.run(() ->
                super.publishFactBase(messageType, payload)
                        .doOnError(err -> logger.error("Fail to publish fact", err))
                        .blockingAwait()
        );
    }

    /**
     * Cannot be called from message handlers.
     * Publish a fact message to the specified environment.
     *
     * @param messageType Message Type of payload
     * @param payload     Payload to publish
     * @param environment Environment to publish to
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> publishFact(String messageType, TLObject payload, String environment) {
        return Try.of(() -> {
            logger.error(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
            throw new NotImplementedException(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
        });
    }

    /**
     * Cannot be called from message handlers.
     * Publish a message to start a message processing in the current environment.
     *
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param messageService Target message service
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> startProcessing(String messageType, TLObject payload, String messageService) {
        return Try.run(() ->
                super.startProcessingBase(messageType, payload, messageService)
                        .doOnError(err -> logger.error("Fail to send start processing message", err))
                        .blockingAwait()
        );
    }

    /**
     * Cannot be called from message handlers.
     * Publish a message to start a message processing to the specified environment.
     *
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param messageService Target message service
     * @param environment    Environment to publish to
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> startProcessing(String messageType, TLObject payload, String messageService, String environment) {
        return Try.of(() -> {
            logger.error(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
            throw new NotImplementedException(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
        });
    }

    /**
     * Cannot be called from message handlers.
     * Submits a timer to publish a fact at a later time.
     *
     * @param timerName      Name of the timer being submitted
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param msUntilExecute Time in milliseconds until the timer executes
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> submitMessageTimer(String timerName, String messageType, TLObject payload, long msUntilExecute) {
        return Try.run(() ->
                super.submitMessageTimerBase(timerName, messageType, payload, msUntilExecute, 0)
                        .doOnError(err -> logger.error("Fail to publish fact", err))
                        .blockingAwait()
        );
    }

    /**
     * Cannot be called from message handlers.
     * Submits a timer to publish a fact at a later time, then repeat the message indefinitely at a set interval.
     *
     * @param timerName      Name of the timer being submitted
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param msUntilExecute Time in milliseconds until the timer executes
     * @param interval       How many of intervalType to wait before repeating the message
     * @param intervalType   Unit of measure for the interval to repeat the message on
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> submitRecurringMessageTimer(String timerName, String messageType, TLObject payload,
                                                 long msUntilExecute, int interval, TimeUnit intervalType) {
        return Try.run(() -> {
                    if (intervalType != TimeUnit.DAYS) {
                        throw new IllegalArgumentException(
                                "Message Timer recur interval type cannot be smaller than days.");

                    } else if (interval < 1) {
                        throw new IllegalArgumentException("Message Timer recur interval cannot be less than 1.");

                    }

                    super.submitMessageTimerBase(timerName, messageType, payload, msUntilExecute,
                            intervalType.toMillis(interval))
                            .doOnError(err -> logger.error("Fail to publish fact", err))
                            .blockingAwait();
                }
        );
    }

    /**
     * ONLY FOR SYSTEM USAGE, DO NOT INVOKE THIS FROM A MODULE.
     * Publish a fact message to the current environment, using fields from a message timer.
     *
     * @param messageType Message Type of payload
     * @param payload     Payload to publish
     * @param timerInfo   Fields that a message timer passes along
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> timerPublishFact(String messageType, TLObject payload, TLMessageTimerHeaderInfo timerInfo) {
        return Try.run(() ->
                super.timerPublishFactBase(messageType, payload, timerInfo)
                        .doOnError(err -> logger.error("Fail to publish fact from timer", err))
                        .blockingAwait()
        );
    }

    /**
     * Cancels a previously submitted message timer.
     *
     * @param timerName Name of the timer being canceled
     * @return Completable will indicate successful canceling of message timer
     */
    @Override
    public Try<Void> cancelMessageTimer(DnpContext context, String timerName) {
        return Try.run(() -> context.transport().events()
                .send(CANCEL_MESSAGE_TIMER_TYPE, MESSAGE_SERVICE_MANAGER_APP,
                        new MessageServiceManagerCancelMessageTimerV1().withTimerName(timerName),
                        MessageServiceManagerCancelMessageTimerResponseV1.class)
                .onFailure(ex -> logger.error("Failed to retrieve Solution ID", ex)));
    }
}
