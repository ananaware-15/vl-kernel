/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.io.FilenameUtils;

import java.util.List;
import java.util.Optional;

/**
 * The class for BaseActivityProcessor that has common methods for both rx and non-rx ActivityProcessor
 */
public abstract class DnpBaseActivityProcessor extends DnpBaseMessageProcessor {

    protected static final String MESSAGE_HANDLER_TYPE_ACTIVITY_TIMER_TAG_VALUE = "activity";

    protected DnpBaseActivityProcessor(DnpMessageProcessorBuilder builder) {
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

    protected abstract Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermidateMessage intermidateMessage);

    /**
     * Abstract method to get annotations for reactive or nonreactive activity handlers
     *
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();

    @Override
    public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .flatMap(this::appendChildLicensePlate)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(this::preProcess)
                .flatMap(this::handleMessage)
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunction(defaultLogger))
                .flatMap(activityMessageReturn -> postProcess(mpfIntermidateMessage, activityMessageReturn))
                .map(List::of);
    }

    protected Single<MPFIntermidateMessage> preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        String topicName = FilenameUtils.removeExtension(mpfIntermidateMessage
                .getMessageInternal()
                .getMpfHeaderInternal()
                .getPayloadSchemaName());
        String appName = moduleContext.getAppName();
        return MessageUtils.decodePayload(mpfIntermidateMessage, moduleContext).map(decodedPayload -> {
            mpfIntermidateMessage.setPayload(decodedPayload);
            return mpfIntermidateMessage;
        }).flatMap(message ->
                JsonSchemaManager.getInstance(moduleContext)
                        .validateJson(vertx, appName, message.getMessageInternal().getPayload(),
                                topicName, this.defaultLogger).toSingleDefault(message));
    }

    // A place holder method that can be extended to have more logic, like marking metrics
    private Single<MessageInternal> postProcess(MPFIntermidateMessage mpfIntermidateMessage,
                                                TLActivityMessageReturnSuccess activityMessageReturnSuccess) {
        return handleSuccessReturn(mpfIntermidateMessage, activityMessageReturnSuccess);
    }

    protected Single<MessageInternal> handleSuccessReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                          TLActivityMessageReturnSuccess activityMessageReturnSuccess) {
        return getDisableTranslation() ? ActivityMessageUtils
                .createActivityMessageInternal(
                        this.defaultLogger,
                        Optional.empty(),
                        mpfIntermidateMessage,
                        activityMessageReturnSuccess
                ) : getTargetArgs(mpfIntermidateMessage)
                .flatMap(translateClient ->
                        ActivityMessageUtils.createActivityMessageInternal(
                                this.defaultLogger,
                                Optional.of(translateClient),
                                mpfIntermidateMessage,
                                activityMessageReturnSuccess));
    }

    private Single<TranslateClient> getTargetArgs(MPFIntermidateMessage mpfIntermidateMessage) {
        if (mpfIntermidateMessage.getContext().blockingGet() instanceof DnpContextRx) {
            return getHandlerArgumentsRx(mpfIntermidateMessage)
                    .map(handleArgs -> handleArgs.getLeft().translate());

        } else if (mpfIntermidateMessage.getContext().blockingGet() instanceof DnpContext) {
            return getHandlerArgumentsNonRx(mpfIntermidateMessage)
                    .map(handleArgs -> handleArgs.getLeft().translate());
        }
        return getHandlerArguments(mpfIntermidateMessage)
                .map(handleArgs -> handleArgs.getLeft().translate());
    }

}
