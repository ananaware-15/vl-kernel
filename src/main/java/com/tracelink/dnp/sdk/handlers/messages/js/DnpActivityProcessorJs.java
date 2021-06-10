/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.js;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import static java.util.Objects.nonNull;

/**
 * The class for java script activity message processor
 */
public class DnpActivityProcessorJs extends DnpBaseActivityProcessor implements DnpMesssageProcessorJs {
    private final MessageHandlerJs<TLActivityMessageReturn> messageHandler;

    /**
     * The constructor method for DnpActivityProcessorJs
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpActivityProcessorJs(DnpMessageProcessorBuilder builder) {
        super(builder);
        this.messageHandler = new MessageHandlerJs<>(moduleContext, jsMessageHandlerInfo,
                jsContextPoolSupplier);
        setFileMonitorSource(fileMonitor, messageHandler.getSourceCodeLocation(),
                messageHandler::reloadSourceFile);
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
    protected String getLoggerName() {
        return nonNull(messageHandler) ? messageHandler.getClass().getName() : this.getClass().getName();
    }

    @Override
    protected Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
            .filter(val -> val)
            .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
            .flatMap(x -> getHandlerArguments(mpfIntermidateMessage))
                .flatMap(handlerArgs -> messageHandler.processMessage(
                        handlerArgs.getLeft(),
                        handlerArgs.getMiddle(),
                        handlerArgs.getRight(),
                        TLActivityMessageReturnSuccess.class,
                        TLActivityMessageReturnError.class)
                        .flatMap(ActivityMessageUtils.handleActivityMessageReturn()));
    }
}
