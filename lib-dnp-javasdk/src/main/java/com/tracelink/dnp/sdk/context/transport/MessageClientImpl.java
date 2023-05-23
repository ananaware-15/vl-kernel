/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerresponsev1.MessageServiceManagerCancelMessageTimerResponseV1;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerv1.MessageServiceManagerCancelMessageTimerV1;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.NotImplementedException;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;

/**
 * The implementation class for non-rx message client
 */
public class MessageClientImpl extends MessageClientBase implements MessageClient {

    private final EventClient eventClient;
    private final MPFContextReqsCarrier contextReqs;

    /**
     * Constructor.
     *
     * @param logger        - logger
     * @param header        - internal header
     * @param moduleContext - the module context
     * @param vertx         - vertx instance
     * @param eventClient   - event client
     * @param contextReqs   - context reqs
     */
    public MessageClientImpl(ContextLogger logger, HeadersInternalRequestHeaderV2 header,
                             ModuleContext moduleContext, Vertx vertx, EventClient eventClient,
                             MPFContextReqsCarrier contextReqs) {
        super(logger, header, moduleContext, vertx, contextReqs);
        this.contextReqs = contextReqs;
        this.eventClient = eventClient;
    }

    /**
     * Copy constructor.
     *
     * @param client  - Client to copy
     * @param headers - Headers to use
     * @param logger  - Context logger
     */
    public MessageClientImpl(MessageClient client, Headers headers, ContextLogger logger) {
        super((MessageClientImpl) client, (HeadersImpl) headers, logger);
        this.contextReqs = ((MessageClientImpl) client).contextReqs;
        this.eventClient = ((MessageClientImpl) client).eventClient;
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
        return ScheduledRxUtils.tryFromCompletable(publishFactBase(messageType, payload))
                .onFailure(ex -> logger.error("Fail to publish fact", ex));
    }

    /**
     * Only for use with MPF V2.
     * Cannot be called from message handlers.
     * Publish a fact message to the current environment with message options.
     *
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param messageOptions Message config options
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> publishFact(String messageType, TLObject payload, MessageOptions messageOptions) {
        return ScheduledRxUtils.tryFromCompletable(publishFactBase(messageType, payload, messageOptions))
                .onFailure(ex -> logger.error("Fail to publish fact", ex));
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
    @Deprecated
    @Override
    public Try<Void> startProcessing(String messageType, TLObject payload, String messageService) {
        return ScheduledRxUtils.tryFromCompletable(startProcessingBase(messageType, payload, messageService))
                .onFailure(ex -> logger.error("Fail to send start processing message", ex));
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
    @Deprecated
    @Override
    public Try<Void> startProcessing(String messageType, TLObject payload, String messageService, String environment) {
        return Try.of(() -> {
            logger.error(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
            throw new NotImplementedException(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
        });
    }

    /**
     * Cannot be called from message handlers.
     * Publish a V2 message to a Decider, Activity, or Message Flow handler.
     *
     * @param messageType    Message Type of payload
     * @param messageService Target message service
     * @param payload        Payload to publish
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> sendRequest(String messageType, String messageService, TLObject payload) {
        return ScheduledRxUtils.tryFromCompletable(sendRequestBase(messageType, messageService, payload))
                .onFailure(ex -> logger.error("Fail to send request message", ex));
    }

    /**
     * Cannot be called from message handlers.
     * Publish a V2 message to a Decider, Activity, or Message Flow handler with a custom retrial config.
     *
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param messageService Target message service
     * @param messageOptions Object holding optional params for the message
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> sendRequest(String messageType, String messageService, TLObject payload,
                                 MessageOptions messageOptions) {
        return ScheduledRxUtils.tryFromCompletable(sendRequestBase(messageType, messageService, payload,
                messageOptions))
                .onFailure(ex -> logger.error("Fail to send request message", ex));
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
        return ScheduledRxUtils.tryFromCompletable(
                submitMessageTimerBase(timerName, messageType, payload, msUntilExecute, 0, null,
                        new MessageOptions()));
    }

    /**
     * Cannot be called from message handlers.
     * Submits a timer to publish a fact at a later time with MessageOptions.
     *
     * @param timerName      Name of the timer being submitted
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param msUntilExecute Time in milliseconds until the timer executes
     * @param messageOptions Object containing configuration options for the message
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> submitMessageTimer(String timerName, String messageType, TLObject payload, long msUntilExecute,
                                        MessageOptions messageOptions) {
        return ScheduledRxUtils.tryFromCompletable(
                submitMessageTimerBase(timerName, messageType, payload, msUntilExecute, 0, null, messageOptions));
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
        return ScheduledRxUtils.tryFromCompletable(
                submitRecurringTimerBase(timerName, messageType, payload, msUntilExecute,
                        interval, intervalType, new MessageOptions()));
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
     * @param messageOptions Object containing message configuration options
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> submitRecurringMessageTimer(String timerName, String messageType, TLObject payload,
                                                 long msUntilExecute, int interval, TimeUnit intervalType,
                                                 MessageOptions messageOptions) {
        return ScheduledRxUtils.tryFromCompletable(
                submitRecurringTimerBase(timerName, messageType, payload, msUntilExecute,
                        interval, intervalType, messageOptions));
    }

    /**
     * Cancels a previously submitted message timer.
     *
     * @param timerName Name of the timer being canceled
     * @return Completable will indicate successful canceling of message timer
     */
    @Override
    public Try<Void> cancelMessageTimer(String timerName) {
        return eventClient.send(CANCEL_MESSAGE_TIMER_TYPE, MESSAGE_SERVICE_MANAGER_APP,
                new MessageServiceManagerCancelMessageTimerV1().withTimerName(timerName),
                MessageServiceManagerCancelMessageTimerResponseV1.class)
                .onFailure(ex -> logger.error("Fail to cancel message timer", ex))
                .map(ign -> null);
    }
}
