/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.js;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;
import java.util.function.Function;

/**
 * The class for java script notification message processor
 */
public class DnpNotificationProcessorJs extends DnpBaseNotificationProcessor {


    private final MessageHandlerJs<TLNotificationMessageReturn> messageHandler;
    private final TLMessageHandler annotationInformation;

    /**
     * The constructor method for DnpNotificationProcessorJs
     *
     * @param vertx         - vertx
     * @param threadPool    - thread pool to execute non-reactive message handlers
     * @param moduleConfig  - module configs
     * @param moduleContext - module context
     * @param licensePlate  - license plate
     * @param handlerInfo   -  handler info
     * @param poolSupplier  - pool Supplier
     */
    public DnpNotificationProcessorJs(Vertx vertx,
                                      ExecutorService threadPool,
                                      JsonObject moduleConfig,
                                      ModuleContext moduleContext,
                                      String licensePlate,
                                      MessageHandler handlerInfo,
                                      Function<String, GraalContextPool> poolSupplier) {

        super(vertx, threadPool, moduleConfig, moduleContext, licensePlate);
        this.messageHandler = new MessageHandlerJs<>(moduleContext, handlerInfo, poolSupplier);
        this.annotationInformation = handlerInfo.toTlMessageHandler();
        initMessageServiceAndType();
    }

    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return Try.success(this.annotationInformation);
    }

    @Override
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return mpfIntermidateMessage.getContext()
                .switchIfEmpty(Maybe.error(new MPFInternalServerErrorException("Fail to get DnpContextJs")))
                .toSingle()
                .map(DnpContextJs.class::cast)
                .flatMap(dnpContextJs -> messageHandler.processMessage(
                        dnpContextJs,
                        mpfContext,
                        mpfIntermidateMessage.getPayload(),
                        TLNotificationMessageReturnSuccess.class,
                        TLNotificationMessageReturnError.class)
                        .onErrorResumeNext(err -> Single.error(new MessageProcessException(err.getMessage(), err)))
                        .flatMap(NotificationMessageUtils.handleNotificationMessageReturn()));
    }
}
