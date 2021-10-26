/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpActivityProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpDeciderProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpNotificationProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpActivityProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpDeciderProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpNotificationProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpActivityProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpDeciderProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpNotificationProcessorRxV1;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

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
    private MPFContextReqsCarrier contextReqs;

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

    public MPFMessageControllerBuilder withContextReqs(MPFContextReqsCarrier contextReqs) {
        this.contextReqs = contextReqs;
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

    private Maybe<TLContext> buildContext() {
        DnpContextBuilder.BuilderType builderType;
        if (messageProcessor instanceof DnpDeciderProcessorNonRxV1
                || messageProcessor instanceof DnpActivityProcessorNonRxV1
                || messageProcessor instanceof DnpNotificationProcessorNonRxV1) {
            builderType = DnpContextBuilder.BuilderType.NON_RX;

        } else if (messageProcessor instanceof DnpDeciderProcessorRxV1
                || messageProcessor instanceof DnpActivityProcessorRxV1
                || messageProcessor instanceof DnpNotificationProcessorRxV1) {
            builderType = DnpContextBuilder.BuilderType.RX;

        } else if (messageProcessor instanceof DnpDeciderProcessorJsV1
                || messageProcessor instanceof DnpActivityProcessorJsV1
                || messageProcessor instanceof DnpNotificationProcessorJsV1) {
            builderType = DnpContextBuilder.BuilderType.JS;

        } else {
            throw new IllegalArgumentException("Invalid message processor");
        }

        return buildTlContextMaybe(builderType);
    }

    /**
     * Build the DnpContext for the message processor, using the type of processor passed in.
     *
     * @param type Type of message processor. Values are NON_RX, RX, and JS
     * @return Built DNPContext stored in a Maybe
     */
    private Maybe<TLContext> buildTlContextMaybe(DnpContextBuilder.BuilderType type) {
        var headers = MessageUtils.getHeadersFromMessage(messageInternal,
                moduleContext, messageProcessor.getName());
        ContextLogger logger = createLoggerForHandler(headers,
                messageProcessor.getClass().getSimpleName(),
                moduleContext);
        if (null != headers) {
            logger.debug("Message Service and Type: " + headers.getEventName());
        }
        return DnpContextBuilder.ofType(type)
                .withConfig(moduleConfig)
                .withHeader(headers)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(contextReqs.getVaultKeyLoader())
                // TODO(TLNK-22453) use MemcachedClientDelegateMap from TLApplicationVerticle
                //  to support memcache client
                .withMemcachedClientDelegateMap(new ConcurrentHashMap<>())
                .withMpfContext(mpfContext)
                .withPolicyVerifier(contextReqs.getPolicyVerifier())
                .withPrefixLookupManager(contextReqs.getPrefixLookupManager())
                .withJsContextPoolSupplier(contextReqs.getPoolSupplier())
                .build();
    }

    private MPFContext buildMpfContext() {
        return MessageUtils.buildMpfContext(messageInternal);
    }
}
