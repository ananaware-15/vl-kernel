/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.adminutils.EventHeaderUtils;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.io.FilenameUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;

/**
 * The class for BaseDeciderProcessor that has common methods for both rx and non-rx DeciderProcessor
 */
public abstract class DnpBaseDeciderProcessor extends DnpBaseMessageProcessor<TLDeciderMessageReturnSuccess> {

    protected static final String MESSAGE_HANDLER_TYPE_DECIDER_TIMER_TAG_VALUE = "decider";

    protected DnpBaseDeciderProcessor(DnpMessageProcessorBuilder builder) {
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
        return Completable.fromRunnable(() -> messageHandlerRegistry.getDeciderHandlers().addDecider(this))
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
        return Completable.fromRunnable(() -> messageHandlerRegistry.getDeciderHandlers().removeDecider(this));
    }

    /**
     * Get prefix for decider
     *
     * @return prefix
     */
    @Override
    public String getPrefix() {
        return moduleContext.getPrefix();
    }

    @Override
    public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .flatMap(this::appendChildLicensePlate)
                .flatMap(this::populateHeader)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), mpfIntermidateMessage))
                .flatMap(message -> wrapMetricInSingle(preProcess(message), preProcessingTimer))
                .flatMap(this::handleMessageBase)
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunction(defaultLogger))
                .flatMap(deciderMessageReturn -> wrapMetricInSingle(
                        postProcess(mpfIntermidateMessage, deciderMessageReturn), postProcessingTimer));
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
    private Single<List<MessageInternal>> postProcess(MPFIntermidateMessage mpfIntermidateMessage,
                                                      TLDeciderMessageReturn deciderMessageReturn) {
        return updateDnpMessageHeaderInternalFromContext(mpfIntermidateMessage)
                .flatMap(intermediateMessage -> handleSuccessReturn(intermediateMessage, (TLDeciderMessageReturnSuccess) deciderMessageReturn));
    }

    /***
     * During processing by the message handler, the application may use lib-admin-utils to change ownership for
     * outbound messages. We need to capture these changes into subsequent requests
     * @param mpfIntermediateMessage
     * @return mpfIntermediateMessage
     */
    private Single<MPFIntermidateMessage> updateDnpMessageHeaderInternalFromContext(MPFIntermidateMessage mpfIntermediateMessage) {
        var context = mpfIntermediateMessage.getContext();
        var coreHeaders = (CoreHeadersImpl) context.headers().event();
        var dnpMessageHeaderInternal = mpfIntermediateMessage.getMessageInternal().getDnpMessageHeaderInternal();

        if (!dnpMessageHeaderInternal.getContextualOwner().equals(coreHeaders.contextualOwner())) {
            dnpMessageHeaderInternal.setContextualOwner(coreHeaders.contextualOwner());
        }
        if (!dnpMessageHeaderInternal.getOwnerId().equals(coreHeaders.ownerId())) {
            dnpMessageHeaderInternal.setOwnerId(context.headers().event().ownerId());
        }
        if (!dnpMessageHeaderInternal.getProcessNetworkId().equals(coreHeaders.processNetworkId())) {
            dnpMessageHeaderInternal.setProcessNetworkId(context.headers().event().processNetworkId());
        }
        if (!dnpMessageHeaderInternal.getAuthzToken().equals(coreHeaders.getAuthZToken())) {
            dnpMessageHeaderInternal.setAuthzToken(coreHeaders.getAuthZToken());
        }
        return Single.just(mpfIntermediateMessage);
    }

    private Single<List<MessageInternal>> handleSuccessReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                              TLDeciderMessageReturnSuccess
                                                                      deciderMessageReturnSuccess) {
        TLDeciderMessage deciderMessage = deciderMessageReturnSuccess.getDeciderMessage();
        if (deciderMessage == null) {
            return Single.error(new MPFBadRequestException("deciderMessage is empty"));
        }
        List<TLFactMessage> factMessages = deciderMessageReturnSuccess.getFacts();

        Single<List<MessageInternal>> factsInternal =
                getTranslateClient(mpfIntermidateMessage)
                        .flatMap(translateClient -> Single.just(factMessages)
                                .flatMapObservable(Observable::fromIterable)
                                .flatMapSingle(tlFactMessage -> {
                                    MessageInternal messageInternal = mpfIntermidateMessage.getMessageInternal()
                                            .clone();
                                    return NotificationMessageUtils.createFactMessageInternal(
                                            this.defaultLogger,
                                            messageInternal.getDnpMessageHeaderInternal(),
                                            tlFactMessage.getMessageType(),
                                            tlFactMessage.getPayload(),
                                            disableTranslation ? Optional.empty() : Optional.of(translateClient)
                                    );
                                })
                                .toList());

        Single<MessageInternal> decisionInternal = getTranslateClient(mpfIntermidateMessage)
                .flatMap(translateClient -> Single.just(deciderMessage)
                        .flatMap(tlDeciderMessage -> {
                            MessageInternal messageInternal = mpfIntermidateMessage.getMessageInternal().clone();
                            return DeciderMessageUtils.createDecisionMessageInternal(this.defaultLogger,
                                    messageInternal, tlDeciderMessage, disableTranslation ? Optional.empty()
                                            : Optional.of(translateClient));
                        }));

        return decisionInternal.zipWith(factsInternal, (decision, facts) -> {
            List<MessageInternal> messageInternals = new ArrayList<>();
            messageInternals.addAll(facts);
            messageInternals.add(decision);
            facts.add(decision);
            return messageInternals;
        });
    }
}
