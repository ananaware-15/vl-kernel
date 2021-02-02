/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.js;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.FileMonitor;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;
import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;
import java.util.function.Function;

/**
 * The class for java script activity message processor
 */
public class DnpActivityProcessorJs extends DnpBaseActivityProcessor {
    private final MessageHandlerJs<TLActivityMessageReturn> messageHandler;

    /**
     * The constructor method for DnpActivityProcessorJs
     * 
     * @param vertx         - vertx
     * @param threadPool    - thread pool to execute non-reactive message handlers
     * @param moduleConfig  - module configs
     * @param moduleContext - module context
     * @param licensePlate  - license plate
     * @param handlerInfo   -  handler info
     * @param poolSupplier  - pool Supplier
     * @param fileMonitor   - file monitor
     */
    public DnpActivityProcessorJs(Vertx vertx,
                                  ExecutorService threadPool,
                                  JsonObject moduleConfig,
                                  ModuleContext moduleContext,
                                  String licensePlate,
                                  MessageHandler handlerInfo,
                                  Function<String, GraalContextPool> poolSupplier,
                                  FileMonitor fileMonitor) {

        super(vertx, threadPool, moduleConfig, moduleContext, licensePlate);
        this.messageHandler = new MessageHandlerJs<>(moduleContext, handlerInfo, poolSupplier);
        setFileMonitorSource(fileMonitor, messageHandler.getSourceCodeLocation(), messageHandler::reloadSourceFile);
        initMessageServiceAndType();
    }

    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return this.messageHandler.getAnnotationInformation();
    }

    @Override
    protected Single<MPFIntermidateMessage> preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        return makePayloadForJsHandler(mpfIntermidateMessage);
    }

    @Override
    protected Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return getHandlerArguments(mpfIntermidateMessage, DnpContextJs.class)
                .flatMap(handlerArgs -> messageHandler.processMessage(
                        handlerArgs.getLeft(),
                        handlerArgs.getMiddle(),
                        handlerArgs.getRight(),
                        TLActivityMessageReturnSuccess.class,
                        TLActivityMessageReturnError.class)
                        .flatMap(ActivityMessageUtils.handleActivityMessageReturn()));
    }
}
