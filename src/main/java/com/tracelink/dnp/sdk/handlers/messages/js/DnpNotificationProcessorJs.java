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
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import static java.util.Objects.nonNull;

/**
 * The class for java script notification message processor
 */
public class DnpNotificationProcessorJs extends DnpBaseNotificationProcessor implements DnpMesssageProcessorJs {
    private final MessageHandlerJs<TLNotificationMessageReturn> messageHandler;

    /**
     * The constructor method for DnpNotificationProcessorJs
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessorJs(DnpMessageProcessorBuilder builder) {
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
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
            .filter(val -> val)
            .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
            .flatMap(x -> getHandlerArguments(mpfIntermidateMessage))
                .flatMap(handlerArgs -> messageHandler.processMessage(
                        handlerArgs.getLeft(),
                        handlerArgs.getMiddle(),
                        handlerArgs.getRight(),
                        TLNotificationMessageReturnSuccess.class,
                        TLNotificationMessageReturnError.class)
                        .flatMap(NotificationMessageUtils.handleNotificationMessageReturn()));
    }
}
