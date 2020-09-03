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

        return Try.of(() -> {
            preflightCheck();
            this.moduleConfig = JsonObject.of(moduleContext.getConfigMap());
            this.context = buildContext();
            this.mpfContext = buildMpfContext();
            this.payload = decodePayload();

            MPFIntermidateMessage mpfIntermidateMessage = new MPFIntermidateMessage(messageInternal, context,
                    mpfContext, payload);

            return new MPFMessageController(mpfIntermidateMessage, messageProcessor);
        }).toSingle();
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

    private TLObject decodePayload() throws DnpException {

        Class payloadClazz = Try.ofNullable(messageInternal.getMpfHeaderInternal().getPayloadSchemaName())
                .map(PojoSchemaUtils::getFullClassName)
                .flatMap(className -> Try.of(() -> moduleContext.getModuleClassLoader().loadClass(className)))
                .orElseThrow(err -> new MPFInternalServerErrorException("Failed to load payload class", err));

        return Try.of(() -> Json.decodeValue(messageInternal.getPayload(), payloadClazz))
                .map(tlObject -> (TLObject) tlObject)
                .orElseThrow(err ->
                        new MPFInvalidConfigurationException("Payload object doesn't match configured schema"));
    }

    private void preflightCheck() throws MPFInternalServerErrorException {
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
            throw new MPFInternalServerErrorException(errMsg);
        }
    }
}
