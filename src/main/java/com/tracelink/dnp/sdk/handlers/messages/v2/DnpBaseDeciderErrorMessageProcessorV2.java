/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.createMpfErrorMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.wrapErrorWithMPFException;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;


/**
 * The class for DnpBaseErrorProcessorRxV2 for base processing of decider error messages.
 * Created by astucki 29MAR2022
 */
public abstract class DnpBaseDeciderErrorMessageProcessorV2 extends DnpBaseDeciderProcessorV2 {

    protected static final String MESSAGE_HANDLER_TYPE_ERROR_TIMER_TAG_VALUE = "error";

    protected DnpBaseDeciderErrorMessageProcessorV2(DnpMessageProcessorV2Builder builder) {
        super(builder);
    }

    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getErrorHandlers().addErrorHandler(this));
    }

    @Override
    public Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getErrorHandlers().removeErrorHandler(this));
    }

    protected abstract <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
            MPFIntermediateMessageV2 intermediateMessage, T payload);

    @Override
    public Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase intermediateMessage) {
        MPFIntermediateMessageV2 messageV2 = (MPFIntermediateMessageV2) intermediateMessage;
        List<MessageStackEntry> originalMessageStack = new ArrayList<>(messageV2.getMessage().getStack());
        return Single.just(messageV2)
                .flatMap(this::updateHeaders)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), im))
                .flatMap(message -> wrapMetricInSingle(preProcess(message), preProcessingTimer))
                .flatMap(intMessage -> handleMessageBase(intMessage, intMessage.getDecodedPayload()))
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(messageV2.getContextLogger() != null
                        ? messageV2.getContextLogger() : defaultLogger))
                .flatMap(deciderMessageReturn -> wrapMetricInSingle(postProcess(messageV2,
                        deciderMessageReturn), postProcessingTimer))
                .onErrorResumeNext(err -> handleError(messageV2, originalMessageStack, err));
    }

    /**
     * Handle Error from Error handler. If there is a parent of the decider service for this handler,
     * sent an error response message upstream to indicate the nested workflow ended in error.
     *
     * @param messageV2                  Message processed by error handler
     * @param messageInErrorMessageStack Message stack of the message that failed
     * @param err                        Encountered error
     * @return Single List of a single error response message
     */
    private Single<List<MPFPayloadBase>> handleError(MPFIntermediateMessageV2 messageV2,
                                                     List<MessageStackEntry> messageInErrorMessageStack,
                                                     Throwable err) {
        EnvironmentManagerMpfErrorPayloadV1 payload =
                (EnvironmentManagerMpfErrorPayloadV1) messageV2.getDecodedPayload();
        messageV2.getContextLogger()
                .debug(() -> "Found messageInError with messageProcessingId "
                        + payload.getData().getMessageProcessingId());
        if (messageInErrorMessageStack.size() < 1) {
            messageV2.getContextLogger()
                    .warn("Message with messageProcessingID {} does not have a "
                                    + "stack. Something must have gone wrong",
                            payload.getData().getMessageProcessingId());
            return Single.error(err);
        } else {
            return getAndUpdateParentMessage(messageV2, messageInErrorMessageStack, err);
        }
    }

    /**
     * Get the parent message from s3 and update its history and childList.
     *
     * @param messageV2                  Intermediate message
     * @param messageInErrorMessageStack Message stack of the message that failed
     * @param err                        Encountered error
     * @return Single List of a single error response message
     */
    private Single<List<MPFPayloadBase>> getAndUpdateParentMessage(MPFIntermediateMessageV2 messageV2,
                                                                   List<MessageStackEntry> messageInErrorMessageStack,
                                                                   Throwable err) {
        MessageStackEntry parentMessageEntry = messageInErrorMessageStack.get(messageInErrorMessageStack.size() - 1);
        return mpfS3Helper.getAndDecodeS3File(parentMessageEntry.getMessageProcessingId(),
                        parentMessageEntry.getMessageProcessingStartedTime(),
                        parentMessageEntry.getOwnerId(messageV2.getUpdatedHeader().getContextualOwner()),
                        parentMessageEntry.getDataspace(messageV2.getUpdatedHeader().getDataspace()),
                        mpfS3Client, messageV2.getContextLogger())
                .flatMap(parentMessage -> {
                    if (!parentMessage.getStack().isEmpty()) {
                        String messageService = parentMessage.getStack().get(parentMessage.getStack().size() - 1)
                                .getMessageService();
                        messageV2.getContextLogger().info("Message with messageProcessingId: "
                                + parentMessage.getMessageProcessingId()
                                + "encountered errors with downstream requests. Notifying parent "
                                + "messageService: " + messageService + ". If the error is retryable, it will "
                                + "be wrapped with a non-retryable MPFException. Errors encountered were:", err);

                        Single<Optional<TranslateClient>> translateClientSingle = disableTranslate
                                ? Single.just(Optional.empty())
                                : getTranslateClient(messageV2).flatMap(client -> Single.just(Optional.of(client)));
                        return translateClientSingle
                                .flatMap(translateClient -> createMpfErrorMessage(messageV2.getContextLogger(),
                                        messageService,
                                        parentMessage,
                                        translateClient,
                                        0,
                                        wrapErrorWithMPFException(err))
                                        .map(message -> (MPFPayloadBase) message).map(List::of));
                    } else {
                        messageV2.getContextLogger()
                                .info("Message with messageProcessingId: {} has no stack. No parent to notify",
                                        parentMessage.getMessageProcessingId());
                        return Single.error(err);
                    }
                }).onErrorResumeNext(s3Err -> {
                    if (!s3Err.equals(err)) {
                        messageV2.getContextLogger()
                                .error("Error encountered getting and updating the message that triggered the "
                                        + "initial error with messageProcessingId: "
                                        + parentMessageEntry.getMessageProcessingId(), s3Err);
                    }
                    return Single.error(err);
                });
    }

    /**
     * Get FQN for error message handlers
     *
     * @return FQN(fullyQualifiedName)
     */
    @Override
    public String getFQN() {
        return disableRouting() ? messageService : getPrefix() + messageService;
    }

    @Override
    public String getName() {
        return String.format("%s:%s", messageService, MPF_DECIDER_ERROR_MESSAGE_TYPE);
    }
}
