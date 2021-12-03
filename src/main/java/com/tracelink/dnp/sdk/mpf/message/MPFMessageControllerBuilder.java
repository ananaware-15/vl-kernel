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
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import static java.util.Objects.isNull;

/**
 * The class to to build MPFMessageController
 */
public class MPFMessageControllerBuilder {

    private MessageInternal messageInternal;
    private TLContext context;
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
                            new MPFIntermidateMessage(messageInternal, mpfContext, contextReqs);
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
        this.mpfContext = buildMpfContext();
        this.payload = messageInternal.getPayload();
        return Completable.complete();
    }

    private MPFContext buildMpfContext() {
        return MessageUtils.buildMpfContext(messageInternal);
    }
}
