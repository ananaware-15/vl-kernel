/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.js;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnError;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.Map;

/**
 * The class for java script decider message processor
 */
public class DnpDeciderProcessorJs extends DnpBaseDeciderProcessor implements DnpMesssageProcessorJs {
    private final JsMessageHandlerEntity<TLDeciderMessageReturn> messageHandler;
    private final Map<MPFMessageClass, Timer> messageHandlerJsTimers = new HashMap<>();

    /**
     * The constructor method for DnpDeciderProcessorJs
     *
     * @param builder       - builder
     */
    public DnpDeciderProcessorJs(DnpMessageProcessorBuilder builder) {

        super(builder);
        this.messageHandler = new JsMessageHandlerEntity<>(moduleContext, jsMessageHandlerInfo,
                jsContextPoolSupplier);
        initMessageServiceAndType();
        buildDeciderProcessorJsMetrics();
    }

    private void buildDeciderProcessorJsMetrics() {
        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(moduleContext);
        for (MPFMessageClass messageClass : MPFMessageClass.values()) {
            messageHandlerJsTimers.put(messageClass, registry.timer(this.getClass(), "message.handler.execution.time",
                    Pair.of("message.class", messageClass.name()),
                    Pair.of("message.handler.type", "decider"),
                    Pair.of("message.handler.code.type", "js")));
        }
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
    protected Single<MPFIntermidateMessage> preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        return makePayloadForJsHandler(mpfIntermidateMessage);
    }

    @Override
    protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
                .flatMap(x -> getHandlerArguments(mpfIntermidateMessage))
                .flatMap(handlerArgs -> messageHandlerJsTimers
                        .get(mpfIntermidateMessage.getMessageInternal().getMpfHeaderInternal().getMessageClass())
                        .record(() -> messageHandler.processMessage(
                                handlerArgs.getLeft(),
                                handlerArgs.getMiddle(),
                                handlerArgs.getRight(),
                                TLDeciderMessageReturnSuccess.class,
                                TLDeciderMessageReturnError.class))
                        .flatMap(DeciderMessageUtils.handleDeciderMessageReturn()));
    }
}
