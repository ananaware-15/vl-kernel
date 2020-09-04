/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MPFInvalidConfigurationException;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static java.util.Objects.isNull;

/**
 * The class to to build MPFMessageController
 */
public  class MPFMessageControllerBuilder {

    private MessageInternal messageInternal;
    private Maybe<TLContext> context;
    private MPFContext mpfContext;
    private TLObject payload;
    private TLMessageProcessor messageProcessor;
    private ModuleContext moduleContext;
    private Vertx vertx;
    private JsonObject moduleConfig;

    public MPFMessageControllerBuilder(){

    }

    public MPFMessageControllerBuilder withMPFMessageInternal(MessageInternal messageInternal) {
        this.messageInternal = messageInternal;
        return this;
    }

    public MPFMessageControllerBuilder withTLMessageProcessor(TLMessageProcessor messageProcessor) {
        this.messageProcessor = messageProcessor;
        return this;
    }

    public MPFMessageControllerBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }


    public MPFMessageControllerBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    /**
     * The method to build MPFMessageController
     * @return      - a MPFMessageController instance for the incoming message
     */
    public Single<MPFMessageController> build() {

            return preflightCheck()
                    .andThen(decodePayload())
                    .map(payload -> {
                        this.moduleConfig = JsonObject.of(moduleContext.getConfigMap());
                        this.context = buildContext();
                        this.mpfContext = buildMpfContext();
                        this.payload = payload;
                        return this;
                    }).map(mpfMessageControllerBuilder -> {
                MPFIntermidateMessage mpfIntermidateMessage = new MPFIntermidateMessage(messageInternal, context,
                        mpfContext, payload);
                return new MPFMessageController(mpfIntermidateMessage, messageProcessor);
            });
    }

    private Maybe<TLContext> buildContext() {
        if (messageProcessor instanceof DnpDeciderProcessor
                || messageProcessor instanceof DnpActivityProcessor
                || messageProcessor instanceof DnpNotificationProcessor) {

            var headers = MessageUtils
                    .getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal(), moduleContext);
            return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX)
                    .withConfig(moduleConfig)
                    .withHeader(headers)
                    .withLogger(createLoggerForHandler(headers,
                            messageProcessor.getClass().getSimpleName(),
                            moduleContext))
                    .withModuleContext(moduleContext)
                    .withVertx(vertx)
                    .build();
        } else if (messageProcessor instanceof DnpDeciderProcessorRx
                || messageProcessor instanceof DnpActivityProcessorRx
                || messageProcessor instanceof DnpNotificationProcessorRx) {
            var headers = MessageUtils
                    .getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal(), moduleContext);
            return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                    .withConfig(moduleConfig)
                    .withHeader(headers)
                    .withLogger(createLoggerForHandler(headers,
                            messageProcessor.getClass().getSimpleName(),
                            moduleContext))
                    .withModuleContext(moduleContext)
                    .withVertx(vertx)
                    .build();
        } else {
            throw new IllegalArgumentException("invalid message processor");
        }
    }

    private MPFContext buildMpfContext() {
        return MessageUtils.buildMpfContext(messageInternal);
    }

    private Single<TLObject> decodePayload(){

        return Single.fromCallable(() -> messageInternal.getMpfHeaderInternal().getPayloadSchemaName())
                .map(PojoSchemaUtils::getFullClassName)
                .map(moduleContext.getModuleClassLoader()::loadClass)
                .onErrorResumeNext(err ->
                        Single.error(new MPFInternalServerErrorException("Failed to load payload class", err)))
                .flatMap(payloadClazz -> Json.decodeValue(messageInternal.getPayload(), payloadClazz).toSingle())
                .map(TLObject.class::cast)
                .onErrorResumeNext(err ->
                        Single.error(new MPFBadRequestException("Payload schema doesn't match configured schema"))
                );

    }

    private Completable preflightCheck() {
        StringBuilder missing = new StringBuilder();
        if (isNull(messageInternal)) {
            missing.append(" messageInternal");
        }
        if (isNull(messageProcessor)) {
            missing.append(" messageProcessor");
        }
        if (isNull(moduleContext)) {
            missing.append(" moduleContext");
        }
        if (isNull(vertx)) {
            missing.append(" vertx");
        }
        if (missing.length() != 0) {
            String errMsg = "Missing" + missing.toString();
            return Completable.error(new MPFInternalServerErrorException(errMsg));
        }
        return Completable.complete();
    }
}
