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
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.io.FilenameUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * The class for BaseDeciderProcessor that has common methods for both rx and non-rx DeciderProcessor
 */
public abstract class DnpBaseDeciderProcessorV1 extends DnpBaseMessageProcessorV1 {

    protected static final String MESSAGE_HANDLER_TYPE_DECIDER_TIMER_TAG_VALUE = "decider";

    protected DnpBaseDeciderProcessorV1(DnpMessageProcessorV1Builder builder) {
        super(builder);
    }

    /**
     * Register decider processor
     *
     * @param context - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() -> messageHandlerRegistry.getDeciderHandlers().addDeciderHandler(this))
                .andThen(Completable.fromRunnable(() ->
                        messageHandlerRegistry.getDeciderHandlers()
                                .addDeciderMessageService(messageService, messageType)
                ));
    }

    /**
     * Un-Register decider processor
     *
     * @param context - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() -> messageHandlerRegistry.getDeciderHandlers().removeDeciderHandler(this));
    }

    /**
     * Abstract method to get annotations for reactive or nonreactive deciders
     *
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();

    /**
     * Get prefix for decider
     *
     * @return prefix
     */
    @Override
    public String getPrefix() {
        return moduleContext.getPrefix();
    }

    protected abstract Single<TLDeciderMessageReturnSuccess> handleMessage(
            MPFIntermediateMessageV1 intermediateMessage);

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
                });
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
    private Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV1 mpfIntermediateMessage,
                                                     TLDeciderMessageReturn deciderMessageReturn) {
        return handleSuccessReturn(mpfIntermediateMessage, (TLDeciderMessageReturnSuccess) deciderMessageReturn);
    }

    private Single<List<MPFPayloadBase>> handleSuccessReturn(MPFIntermediateMessageV1 mpfIntermediateMessage,
                                                             TLDeciderMessageReturnSuccess
                                                                      deciderMessageReturnSuccess) {
        TLDeciderMessage deciderMessage = deciderMessageReturnSuccess.getDeciderMessage();
        if (deciderMessage == null) {
            return Single.error(new MPFBadRequestException("deciderMessage is empty"));
        }
        List<TLFactMessage> factMessages = deciderMessageReturnSuccess.getFacts();

        Single<List<MessageInternal>> factsInternal =
                getTranslateClient(mpfIntermediateMessage)
                        .flatMap(translateClient -> Single.just(factMessages)
                                .flatMapObservable(Observable::fromIterable)
                                .flatMapSingle(tlFactMessage -> {
                                    MessageInternal messageInternal = mpfIntermediateMessage.getMessageInternal()
                                            .clone();
                                    return NotificationMessageUtils.createFactMessageInternal(
                                            this.defaultLogger,
                                            messageInternal.getDnpMessageHeaderInternal(),
                                            tlFactMessage.getMessageType(),
                                            tlFactMessage.getPayload(),
                                            disableTranslate ? Optional.empty() : Optional.of(translateClient)
                                    );
                                })
                                .toList());

        Single<MessageInternal> decisionInternal = getTranslateClient(mpfIntermediateMessage)
                .flatMap(translateClient -> Single.just(deciderMessage)
                        .flatMap(tlDeciderMessage -> {
                            MessageInternal messageInternal = mpfIntermediateMessage.getMessageInternal().clone();
                            return DeciderMessageUtils.createDecisionMessageInternal(this.defaultLogger,
                                    messageInternal, tlDeciderMessage, disableTranslate ? Optional.empty()
                                            : Optional.of(translateClient));
                        }));

        return decisionInternal.zipWith(factsInternal, (decision, facts) -> {
            List<MPFPayloadBase> messageInternals = new ArrayList<>();
            messageInternals.addAll(facts);
            messageInternals.add(decision);
            facts.add(decision);
            return messageInternals;
        });
    }
}
