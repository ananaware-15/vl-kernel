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
import io.reactivex.Completable;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.commons.lang3.NotImplementedException;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;

/**
 * The implementation class for non-rx message client
 */
public class MessageClientImpl extends MessageClientBase implements MessageClient {

    public Completable completable;

    public MessageClientImpl(ContextLogger logger, HeadersInternalRequestHeaderV2 header,
                            ModuleContext moduleContext) {
        super(logger, header, moduleContext);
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
                .wait()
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
        System.out.println("start Processing: " + Thread.currentThread().getName());
        return Try.run(() -> {
                    AtomicBoolean completed = new AtomicBoolean(false);
                    System.out.println("start Processing inside: " + Thread.currentThread().getName());
                    completable = super.startProcessingBase(messageType, payload, messageService)
                            .doOnComplete(() -> {
                                System.out.println("doOnComplete: " + Thread.currentThread().getName());
                                completed.set(true);
                            })
                            .doOnError(err -> {
                                System.out.println("doOnError: " + Thread.currentThread().getName());
                                logger.error("Fail to send start processing message", err);
                                completed.set(true);
                            });
                    try {
                        synchronized (completable) {
                            System.out.println("synchronized completable: " + Thread.currentThread().getName());
                            while (!completed.get()) {
                                System.out.println("while: "
                                        + Thread.currentThread().getName() + " : " + completed.get());
                                completable.subscribe()
                                        .wait();
//                            completable.wait();
                            }
                        }
                    } catch (InterruptedException ie) {
                        System.out.println("InterruptedException: " + Thread.currentThread().getName() + " : " + ie);
                    }
                }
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
            throw new NotImplementedException(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED);
        });
    }
}
