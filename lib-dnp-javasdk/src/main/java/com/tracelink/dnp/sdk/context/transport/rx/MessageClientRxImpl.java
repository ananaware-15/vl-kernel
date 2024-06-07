/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerresponsev1.MessageServiceManagerCancelMessageTimerResponseV1;
import com.tracelink.dnp.pojos.messageservicemanager.cancelmessagetimerv1.MessageServiceManagerCancelMessageTimerV1;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import io.reactivex.Completable;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.NotImplementedException;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;

/**
 * The implementation class for rx message client
 */
public class MessageClientRxImpl extends MessageClientBase implements MessageClientRx {

    private final EventClientRx eventClient;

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
    public MessageClientRxImpl(ContextLogger logger, HeadersInternalRequestHeaderV2 header,
                               ModuleContext moduleContext, Vertx vertx, EventClientRx eventClient,
                               MPFContextReqsCarrier contextReqs) {
        super(logger, header, moduleContext, vertx, contextReqs);
        this.eventClient = eventClient;
    }

    /**
     * Copy constructor.
     *
     * @param client  - Client to copy
     * @param headers - Headers to use
     * @param logger  - Context logger
     */
    public MessageClientRxImpl(MessageClientRx client, Headers headers, ContextLogger logger) {
        super((MessageClientRxImpl) client, (HeadersImpl) headers, logger);
        this.eventClient = ((MessageClientRxImpl) client).eventClient;
    }

    /**
     * Cannot be called from message handlers.
     * Publish a fact message to the current environment.
     *
     * @param messageType Message Type of payload
     * @param payload     Payload to publish
     * @return Completable will indicate successful publishing of message or error
     */
    @Override
    public Completable publishFact(String messageType, TLObject payload) {
        return super.publishFactBase(messageType, payload, new MessageOptions())
                .doOnError(err -> logger.error("Fail to publish fact", err));
    }

    /**
     * Cannot be called from message handlers.
     * Publish a fact message to the current environment with message options.
     *
     * @param messageType       Message Type of payload
     * @param payload           Payload to publish
     * @param messageOptions    Message config options
     * @return Completable will indicate successful publishing of message or error
     */
    @Override
    public Completable publishFact(String messageType, TLObject payload, MessageOptions messageOptions) {
        return super.publishFactBase(messageType, payload, messageOptions);
    }

    /**
     * Cannot be called from message handlers.
     * Publish a fact message to the specified environment.
     *
     * @param messageType Message Type of payload
     * @param payload     Payload to publish
     * @param environment Environment to publish to
     * @return Completable will indicate successful publishing of message or error
     */
    @Deprecated
    @Override
    public Completable publishFact(String messageType, TLObject payload, String environment) {
        logger.error(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
        return Completable.error(new NotImplementedException(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED));
    }

    /**
     * This method is no longer implemented
     *
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param messageService Target message service
     * @return Completable will indicate successful publishing of message or error
     */
    @Deprecated
    @Override
    public Completable startMessageProcessing(String messageType, TLObject payload, String messageService) {
        return super.startProcessingBase();
    }

    /**
     * This method is no longer implemented
     *
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param messageService Target message service
     * @param environment    Environment to publish to
     * @return Completable will indicate successful publishing of message or error
     */
    @Deprecated
    @Override
    public Completable startMessageProcessing(String messageType, TLObject payload,
                                              String messageService, String environment) {
        return startProcessingBase();
    }

    /**
     * Cannot be called from message handlers.
     * Publish a V2 message to a Decider, Activity, or Message Flow handler.
     *
     * @param messageType    Message Type of payload
     * @param messageService Target message service
     * @param payload        Payload to publish
     * @return Completable will indicate successful publishing of message or error
     */
    @Override
    public Completable sendRequest(String messageType, String messageService, TLObject payload) {
        return sendRequestBase(messageType, messageService, payload)
                .doOnError(ex -> logger.error("Fail to send request message", ex));
    }

    /**
     * Cannot be called from message handlers.
     * Publish a V2 message to a Decider, Activity, or Message Flow handler with specified retrial config.
     *
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param messageService Target message service
     * @param messageOptions Message config options
     * @return Completable will indicate successful publishing of message or error
     */
    @Override
    public Completable sendRequest(String messageType, String messageService, TLObject payload,
                                   MessageOptions messageOptions) {
        return sendRequestBase(messageType, messageService, payload, messageOptions)
                .doOnError(ex -> logger.error("Fail to send request message", ex));
    }

    @Override
    public Completable unpauseMessageFlow(
            TLObject payload, String messageProcessingId, String originalPublishedDate, String ownerId) {
        return Completable.error(new MPFBadRequestException("Unpause is now started by updating ProcessStatus on"
                + "your transaction object to \"SUBMITTED\"."));
    }

    /**
     * Cannot be called from message handlers.
     * Submits a timer to publish a fact at a later time.
     *
     * @param timerName      Name of the timer being submitted
     * @param messageType    Message Type of payload
     * @param payload        Payload to publish
     * @param msUntilExecute Time in milliseconds until the timer executes
     * @return Completable will indicate successful publishing of message or error
     */
    @Override
    public Completable submitMessageTimer(String timerName, String messageType, TLObject payload, long msUntilExecute) {
        return super.submitMessageTimerBase(timerName, messageType, payload, msUntilExecute, 0, null,
                        new MessageOptions());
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
     * @return Completable will indicate successful publishing of message or error
     */
    @Override
    public Completable submitMessageTimer(String timerName, String messageType, TLObject payload, long msUntilExecute,
                                          MessageOptions messageOptions) {
        return super.submitMessageTimerBase(timerName, messageType, payload, msUntilExecute, 0, null, messageOptions);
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
     * @return Completable will indicate successful publishing of message or error
     */
    @Override
    public Completable submitRecurringMessageTimer(String timerName, String messageType, TLObject payload,
                                                   long msUntilExecute, int interval, TimeUnit intervalType) {
        return super.submitRecurringTimerBase(timerName, messageType, payload, msUntilExecute,
                interval, intervalType, new MessageOptions());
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
     * @param messageOptions Object containing configuration options for the message
     * @return Completable will indicate successful publishing of message or error
     */
    @Override
    public Completable submitRecurringMessageTimer(String timerName, String messageType, TLObject payload,
                                                   long msUntilExecute, int interval, TimeUnit intervalType,
                                                   MessageOptions messageOptions) {
        return super.submitRecurringTimerBase(timerName, messageType, payload, msUntilExecute,
                interval, intervalType, messageOptions);
    }

    /**
     * Cancels a previously submitted message timer.
     *
     * @param timerName Name of the timer being canceled
     * @return Completable will indicate successful canceling of message timer
     */
    @Override
    public Completable cancelMessageTimer(String timerName) {
        return eventClient.send(CANCEL_MESSAGE_TIMER_TYPE, MESSAGE_SERVICE_MANAGER_APP,
                        new MessageServiceManagerCancelMessageTimerV1().withTimerName(timerName),
                        MessageServiceManagerCancelMessageTimerResponseV1.class)
                .flatMapCompletable(response -> Completable.complete());
    }

    /**
     * ONLY FOR TIMER MANAGER USAGE.
     * Publish a fact message to the current environment, using fields from a message timer.
     *
     * @param factHolder    timerFactHolder with timer params
     * @return Completable that indicates success or failure of the operation
     */
    public Completable timerPublishFact(TimerFactHolder factHolder) {
        return super.timerPublishFactBase(factHolder)
                .doOnError(err -> logger.error("Fail to publish fact from timer", err));
    }

    /**
     * ONLY FOR TIMER MANAGER USAGE.
     * Publish a request message to the current environment, using fields from a message timer.
     *
     * @param requestHolder    timerRequestHolder with timer params
     * @return Completable that indicates success or failure of the operation
     */
    public Completable timerPublishRequest(TimerRequestHolder requestHolder) {
        return super.timerPublishRequestBase(requestHolder)
                .doOnError(err -> logger.error("Fail to publish request from timer", err));
    }

    /**
     * ONLY FOR TIMER MANAGER USAGE.
     * Publish a request or response message to the current environment, using fields from a message timer.
     *
     * @param requestHolder    timerRequestHolder with timer params
     * @return Completable that indicates success or failure of the operation
     */
    public Completable timerPublishRequestOrResponse(TimerRequestHolder requestHolder) {
        return super.timerPublishRequestOrResponseBase(requestHolder)
                .doOnError(err -> logger.error("Fail to publish request or response from timer", err));
    }

    /**
     * Allows Worldview to unpause a transaction if it's being updated from PAUSED to SUBMITTED processStatus.
     *
     * @param payload             Updated payload for transaction
     * @param messageProcessingId Original message that was paused
     * @param ownerId             Owner for object
     * @return Completable if successful
     */
    public Completable unpauseTransactionWorkflowInternal(
            TLObject payload, String messageProcessingId, String ownerId) {
        return unpauseTransactionWorkflowBase(payload, messageProcessingId, ownerId);
    }
}
