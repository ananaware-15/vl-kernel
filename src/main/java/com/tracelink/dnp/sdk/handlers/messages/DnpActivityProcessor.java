/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.Map;

/**
 * The class for non-reactive activity processor
 */
public class DnpActivityProcessor extends DnpBaseActivityProcessor implements DnpMessageProcessor {

    private final Map<MPFMessageClass, Timer> messageHandlerTimers = new HashMap<>();

    /**
     * The constructor method for DnpActivityProcessor
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpActivityProcessor(DnpMessageProcessorBuilder builder) {

        super(builder);
        initMessageServiceAndType();
        buildActivityProcessorMetrics();
    }
    
    private void buildActivityProcessorMetrics() {
        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(moduleContext);
        for (MPFMessageClass messageClass : MPFMessageClass.values()) {
            messageHandlerTimers.put(messageClass, registry.timer(this.getClass(), "message.handler.execution.time",
                    Pair.of("message.class", messageClass.name()),
                    Pair.of("message.handler.type", "activity"),
                    Pair.of("message.handler.code.type", "non.rx")));
        }
    }

    /**
     * Get annotations for non-reactive active handler
     *
     * @return Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(activityMessageHandler.getClass(), TLMessageHandler.class);
    }

    @Override
    protected Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.defer(() -> handleMessageNonRx(mpfIntermidateMessage))
                .subscribeOn(Schedulers.io());
    }

    private Single<TLActivityMessageReturnSuccess> handleMessageNonRx(MPFIntermidateMessage mpfIntermidateMessage) {

        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();


        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
                .flatMap(x -> Try.of(() -> mpfIntermidateMessage.getContext().blockingGet())
                        .mapException(Throwable::getCause)
                        .map(DnpContext.class::cast)
                        .map(dnpContext -> messageHandlerTimers
                                .get(mpfIntermidateMessage
                                        .getMessageInternal().getMpfHeaderInternal().getMessageClass())
                                .record(() -> activityMessageHandler
                                        .processMessage(dnpContext, mpfContext, mpfIntermidateMessage.getPayload())))
                        .mapException(err -> new MessageProcessException(err.getMessage(), err))
                        .flatMap(activityMessageReturn -> {
                            if (!activityMessageReturn.isError()) {
                                return Try.success(activityMessageReturn)
                                        .map(TLActivityMessageReturnSuccess.class::cast);
                            } else {
                                TLMessageErrorResponse errorResponse =
                                        ((TLActivityMessageReturnError) activityMessageReturn).getErrorResponse();
                                return Try.failure(MPFErrorHandlingUtil
                                        .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
                            }
                        })
                        .toSingle());
    }
}
