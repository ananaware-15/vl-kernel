/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageHistoryEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildResponseDetails;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageErrorDetails;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;

import org.apache.commons.lang3.StringUtils;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.createMpfErrorMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;


/**
 * The class for DnpBaseErrorProcessorRxV2 for base processing of decider error messages.
 * Created by astucki 29MAR2022
 */
public abstract class DnpBaseErrorProcessorV2 extends DnpBaseDeciderProcessorV2 {

    protected static final String MESSAGE_HANDLER_TYPE_ERROR_TIMER_TAG_VALUE = "error";

    protected DnpBaseErrorProcessorV2(DnpMessageProcessorV2Builder builder) {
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
        return Single.just(messageV2)
                .flatMap(this::updateHeaders)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), im))
                .flatMap(message -> wrapMetricInSingle(preProcess(message), preProcessingTimer))
                .flatMap(intMessage -> handleMessageBase(intMessage, intMessage.getDecodedPayload()))
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(defaultLogger))
                .flatMap(deciderMessageReturn -> wrapMetricInSingle(postProcess(messageV2,
                        deciderMessageReturn), postProcessingTimer))
                .onErrorResumeNext(err -> handleError(messageV2, err));
    }

    /**
     * Handle Error from Error handler. If there is a parent of the decider service for this handler,
     * sent an error response message upstream to indicate the nested workflow ended in error.
     *
     * @param messageV2 Message processed by error handler
     * @param err       Encountered error
     * @return Single List of a single error response message
     */
    private Single<List<MPFPayloadBase>> handleError(MPFIntermediateMessageV2 messageV2, Throwable err) {
        EnvironmentManagerMpfErrorPayloadV1 payload =
                (EnvironmentManagerMpfErrorPayloadV1) messageV2.getDecodedPayload();
        defaultLogger.debug(() -> "Found messageInError with messageProcessingId "
                + payload.getData().getMessageProcessingId());
        if (messageV2.getMessage().getStack().size() < 1) {
            defaultLogger.warn("Message with messageProcessingID {} does not have a "
                            + "stack. Something must have gone wrong",
                    payload.getData().getMessageProcessingId());
            return Single.error(err);
        } else {
            return getAndUpdateParentMessage(messageV2, err,
                    MessageUtils.createDNPMessageHeader(messageV2.getUpdatedHeader()));
        }
    }

    /**
     * Get the parent message from s3 and update its history and childList.
     *
     * @param messageV2 Intermediate message
     * @param err       Encountered error
     * @param header    Message Header
     * @return Single List of a single error response message
     */
    private Single<List<MPFPayloadBase>> getAndUpdateParentMessage(MPFIntermediateMessageV2 messageV2,
                                                                   Throwable err,
                                                                   DNPMessageHeaderInternal header) {
        MessageStackEntry parentMessageEntry =
                messageV2.getMessage().getStack().get(messageV2.getMessage().getStack().size() - 1);
        return mpfS3Helper.getAndDecodeS3File(parentMessageEntry.getMessageProcessingId(),
                        parentMessageEntry.getMessageProcessingStartedTime(), header, mpfS3Client)
                .flatMap(parentMessage -> {
                    if (!parentMessage.getStack().isEmpty()) {
                        MessageStackEntry stackEntry = parentMessage.getStack()
                                .get(parentMessage.getStack().size() - 1);
                        defaultLogger.info("Message with messageProcessingId: {} encountered errors with downstream "
                                        + "requests. Notifying parent messageService: {}",
                                parentMessage.getMessageProcessingId(), stackEntry.getMessageService());

                        Single<Optional<TranslateClient>> translateClientSingle = disableTranslate
                                ? Single.just(Optional.empty())
                                : getTranslateClient(messageV2).flatMap(client -> Single.just(Optional.of(client)));
                        return translateClientSingle
                                .flatMap(translateClient -> createMpfErrorMessage(messageV2.getContextLogger(),
                                        parentMessage.getStack().get(parentMessage.getStack().size() - 1)
                                                .getMessageService(),
                                        parentMessage,
                                        parentMessage.getMessageProcessingId(),
                                        parentMessage.getMessageProcessingStartedTime(),
                                        parentMessage.getContext().getHeaders(),
                                        translateClient,
                                        parentMessage.getStack(),
                                        parentMessage.getRetrialConfiguration(),
                                        0,
                                        parentMessage.getStepName(),
                                        err,
                                        parentMessage.getS3Details())
                                        .map(message -> (MPFPayloadBase) message).map(List::of));
                    } else {
                        defaultLogger.info("Message with messageProcessingId: {} has no stack. No parent to notify",
                                parentMessage.getMessageProcessingId());
                        return Single.just(new ArrayList<MPFPayloadBase>());
                    }
                }).onErrorResumeNext(s3Err -> {
                    defaultLogger.error("Error encountered Getting and updating the message that triggered the "
                            + "initial error with messageProcessingId: "
                            + parentMessageEntry.getMessageProcessingId(), s3Err);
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
        return messageService;
    }
}
