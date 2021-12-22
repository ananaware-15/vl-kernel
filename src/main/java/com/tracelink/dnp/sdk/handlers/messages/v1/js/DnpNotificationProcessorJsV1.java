/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.js;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseNotificationProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

/**
 * The class for java script notification message processor
 */
public class DnpNotificationProcessorJsV1 extends DnpBaseNotificationProcessorV1 implements DnpMessageProcessorJsV1 {
    private final JsMessageHandlerEntityV1<TLNotificationMessageReturn> messageHandler;

    /**
     * The constructor method for DnpNotificationProcessorJs
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessorJsV1(DnpMessageProcessorV1Builder builder) {
        super(builder);
        this.messageHandler = new JsMessageHandlerEntityV1<>(moduleContext, jsMessageHandlerInfo,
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
    protected Single<MPFIntermediateMessageV1> preProcess(MPFIntermediateMessageV1 mpfIntermediateMessage) {
        return makePayloadForJsHandler(mpfIntermediateMessage);
    }

    @Override
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(
            MPFIntermediateMessageV1 mpfIntermediateMessage) {
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermediateMessage, mpfIntermediateMessage.getPayload())
                .flatMap(x -> getHandlerArguments(mpfIntermediateMessage))
                .flatMap(handlerArgs -> {
                    Timer.Sample sample = Timer.start();
                    return messageHandler.processMessage(handlerArgs.getLeft(),
                                    handlerArgs.getMiddle(),
                                    handlerArgs.getRight(),
                                    TLNotificationMessageReturnSuccess.class,
                                    TLNotificationMessageReturnError.class)
                            .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(mpfIntermediateMessage,
                                            MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE,
                                            MESSAGE_HANDLER_CODE_TYPE_JS_TIMER_TAG_VALUE)))
                            .flatMap(NotificationMessageUtils.handleNotificationMessageReturn());
                });
    }
}
