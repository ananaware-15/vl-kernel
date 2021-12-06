/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.js;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

/**
 * The class for java script notification message processor
 */
public class DnpNotificationProcessorJs extends DnpBaseNotificationProcessor implements DnpMesssageProcessorJs {
    private final JsMessageHandlerEntity<TLNotificationMessageReturn> messageHandler;

    /**
     * The constructor method for DnpNotificationProcessorJs
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessorJs(DnpMessageProcessorBuilder builder) {
        super(builder);
        this.messageHandler = new JsMessageHandlerEntity<>(moduleContext, jsMessageHandlerInfo,
                jsContextPoolSupplier);
        initMessageServiceAndType();
    }

    @Override
    public JsEntity getEntity() {
        return messageHandler;
    }

    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return this.messageHandler.getAnnotationInformation();
    }

    @Override
    public DnpContextBuilder.BuilderType getBuilderType() {
        return BUILDER_TYPE;
    }

    @Override
    protected Single<MPFIntermidateMessage> preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        return makePayloadForJsHandler(mpfIntermidateMessage);
    }

    @Override
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
                .flatMap(x -> getHandlerArguments(mpfIntermidateMessage))
                .flatMap(handlerArgs -> {
                    Timer.Sample sample = Timer.start();
                    return messageHandler.processMessage(handlerArgs.getLeft(),
                                    handlerArgs.getMiddle(),
                                    handlerArgs.getRight(),
                                    TLNotificationMessageReturnSuccess.class,
                                    TLNotificationMessageReturnError.class)
                            .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(mpfIntermidateMessage,
                                            MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE,
                                            MESSAGE_HANDLER_CODE_TYPE_JS_TIMER_TAG_VALUE)))
                            .flatMap(NotificationMessageUtils.handleNotificationMessageReturn());
                });
    }
}
