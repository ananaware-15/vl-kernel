/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.NotImplementedException;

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
     * @param payload Payload to publish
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
     * @param payload Payload to publish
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
     * @param messageType Message Type of payload
     * @param payload Payload to publish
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
     * @param messageType Message Type of payload
     * @param payload Payload to publish
     * @param messageService Target message service
     * @param environment Environment to publish to
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> startProcessing(String messageType, TLObject payload, String messageService, String environment) {
        return Try.of(() -> {
            logger.error(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
            throw new NotImplementedException(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
        });
    }
}
