/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.js.DnpActivityProcessorJs;
import com.tracelink.dnp.sdk.handlers.messages.js.DnpDeciderProcessorJs;
import com.tracelink.dnp.sdk.handlers.messages.js.DnpNotificationProcessorJs;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static java.util.Objects.isNull;

/**
 * The class to to build MPFMessageController
 */
public class MPFMessageControllerBuilder {

    private MessageInternal messageInternal;
    private Maybe<TLContext> context;
    private MPFContext mpfContext;
    private String payload;
    private TLMessageProcessor messageProcessor;
    private ModuleContext moduleContext;
    private Vertx vertx;
    private JsonObject moduleConfig;

    public MPFMessageControllerBuilder() {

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
     *
     * @return - a MPFMessageController instance for the incoming message
     */
    public Single<MPFMessageController> build() {
        return preflightCheck()
                .andThen(Single.fromCallable(() -> {
                    MPFIntermidateMessage mpfIntermidateMessage =
                            new MPFIntermidateMessage(messageInternal, context, mpfContext);
                    return new MPFMessageController(mpfIntermidateMessage, messageProcessor);
                }));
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
                    // TODO(TLNK-22453) use MemcachedClientDelegateMap from TLApplicationVerticle
                    //  to support memcache client
                    .withMemcachedClientDelegateMap(new ConcurrentHashMap<>())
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
                    // TODO(TLNK-22453) use MemcachedClientDelegateMap from TLApplicationVerticle
                    //  to support memcache client
                    .withMemcachedClientDelegateMap(new ConcurrentHashMap<>())
                    .build();
        } else if (messageProcessor instanceof DnpDeciderProcessorJs
                || messageProcessor instanceof DnpActivityProcessorJs
                || messageProcessor instanceof DnpNotificationProcessorJs) {
            var headers = MessageUtils
                    .getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal(), moduleContext);
            return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.JS)
                    .withConfig(moduleConfig)
                    .withHeader(headers)
                    .withLogger(createLoggerForHandler(headers,
                            messageProcessor.getClass().getSimpleName(),
                            moduleContext))
                    .withModuleContext(moduleContext)
                    .withVertx(vertx)
                    // TODO(TLNK-22453) use MemcachedClientDelegateMap from TLApplicationVerticle
                    //  to support memcache client
                    .withMemcachedClientDelegateMap(new ConcurrentHashMap<>())
                    .build();
        } else {
            throw new IllegalArgumentException("invalid message processor");
        }
    }

    private MPFContext buildMpfContext() {
        return MessageUtils.buildMpfContext(messageInternal);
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
        this.moduleConfig = JsonObject.of(moduleContext.getConfigMap());
        this.context = buildContext();
        this.mpfContext = buildMpfContext();
        this.payload = messageInternal.getPayload();
        return Completable.complete();
    }

}
