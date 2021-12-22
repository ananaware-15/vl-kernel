/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v1;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.io.FilenameUtils;

import java.util.List;
import java.util.Optional;

/**
 * The class for BaseActivityProcessor that has common methods for both rx and non-rx ActivityProcessor
 */
public abstract class DnpBaseActivityProcessorV1 extends DnpBaseMessageProcessorV1 {

    protected static final String MESSAGE_HANDLER_TYPE_ACTIVITY_TIMER_TAG_VALUE = "activity";

    protected DnpBaseActivityProcessorV1(DnpMessageProcessorV1Builder builder) {
        super(builder);
    }

    /**
     * Register activity processor
     *
     * @param context - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() -> messageHandlerRegistry.getActivityHandlers().addActivityHandler(this))
                .andThen(Completable.fromRunnable(() ->
                        messageHandlerRegistry.getActivityHandlers()
                                .addActivityMessageService(messageService, messageType)));
    }

    /**
     * Un-Register activity processor
     *
     * @param context - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getActivityHandlers().removeActivityHandler(this));
    }

    /**
     * Get prefix for activity handler
     *
     * @return prefix
     */
    @Override
    public String getPrefix() {

        return moduleContext.getPrefix();
    }

    protected abstract Single<TLActivityMessageReturnSuccess> handleMessage(
            MPFIntermediateMessageV1 intermediateMessage);

    /**
     * Abstract method to get annotations for reactive or nonreactive activity handlers
     *
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();

    @Override
    public Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase intermediateMessage) {
        MPFIntermediateMessageV1 mpfIntermediateMessage = (MPFIntermediateMessageV1) intermediateMessage;
        return Single.just(mpfIntermediateMessage)
                .flatMap(this::appendChildLicensePlate)
                .flatMap(this::populateHeader)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), mpfIntermediateMessage))
                .flatMap(message -> {
                    Timer.Sample sample = Timer.start();
                    return preProcess(message)
                            .doOnEvent((resp, ex) -> sample.stop(preProcessingTimer));
                })
                .flatMap(this::handleMessage)
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunction(defaultLogger))
                .flatMap(messageReturn -> {
                    Timer.Sample sample = Timer.start();
                    return postProcess(mpfIntermediateMessage, messageReturn)
                            .doOnEvent((messageInternals, throwable) -> sample.stop(postProcessingTimer));
                })
                .map(List::of);
    }

    protected Single<MPFIntermediateMessageV1> preProcess(MPFIntermediateMessageV1 mpfIntermediateMessage) {

        String topicName = FilenameUtils.removeExtension(mpfIntermediateMessage
                .getMessageInternal()
                .getMpfHeaderInternal()
                .getPayloadSchemaName());
        String appName = moduleContext.getAppName();
        return MessageUtils.decodePayload(mpfIntermediateMessage, moduleContext).map(decodedPayload -> {
            mpfIntermediateMessage.setPayload(decodedPayload);
            return mpfIntermediateMessage;
        }).flatMap(message ->
                JsonSchemaManager.getInstance(moduleContext)
                        .validateJson(vertx, appName, message.getMessageInternal().getPayload(),
                                topicName, this.defaultLogger).toSingleDefault(message));
    }

    // A place holder method that can be extended to have more logic, like marking metrics
    private Single<MessageInternal> postProcess(MPFIntermediateMessageV1 mpfIntermediateMessage,
                                                TLActivityMessageReturnSuccess activityMessageReturnSuccess) {
        return handleSuccessReturn(mpfIntermediateMessage, activityMessageReturnSuccess);
    }

    protected Single<MessageInternal> handleSuccessReturn(MPFIntermediateMessageV1 mpfIntermediateMessage,
                                                          TLActivityMessageReturnSuccess activityMessageReturnSuccess) {
        return getTranslateClient(mpfIntermediateMessage).flatMap(translateClient -> ActivityMessageUtils
                .createActivityMessageInternal(this.defaultLogger, disableTranslate ? Optional.empty()
                                : Optional.of(translateClient), mpfIntermediateMessage,
                        activityMessageReturnSuccess));
    }

}
