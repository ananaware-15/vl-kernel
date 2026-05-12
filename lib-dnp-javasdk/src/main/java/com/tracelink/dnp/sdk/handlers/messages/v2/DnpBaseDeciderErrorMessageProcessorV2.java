/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;


/**
 * The class for DnpBaseErrorProcessorRxV2 for base processing of decider error messages.
 * Created by astucki 29MAR2022
 */
public abstract class DnpBaseDeciderErrorMessageProcessorV2 extends DnpBaseDeciderProcessorV2 {

    protected static final String MESSAGE_HANDLER_TYPE_ERROR_TIMER_TAG_VALUE = "error";
    public static final String USE_LINEAR_BACKOFF = "mpfUseLinearBackoff";
    public static final String MAX_BACKOFF_IN_SECONDS = "mpfMaxBackoffInSeconds";
    public static final boolean DEFAULT_USE_LINEAR_BACKOFF = false;
    public static final long DEFAULT_MAX_BACKOFF_IN_SECONDS = 43200; // 12 hours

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
        if (isDefaultHandler && !TLMessagePipelineManager.isPodShuttingDown()) {
            return Completable.fromAction(() ->
                    defaultLogger.info("Skipped unregistering of default error message handler: {}", getName()));
        }
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getErrorHandlers().removeErrorHandler(this));
    }

    protected abstract <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
            MPFIntermediateMessageV2 intermediateMessage, T payload);

    @Override
    public Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase intermediateMessage,
                                                       MPFS3Helper mpfS3Helper) {
        MPFIntermediateMessageV2 messageV2 = (MPFIntermediateMessageV2) intermediateMessage;
        AtomicReference<TraceMessageOperationInformation> operationInfoRef = new AtomicReference<>();
        AtomicReference<TLOperation> operationRef = new AtomicReference<>();
        AtomicReference<String> licensePlateRef = new AtomicReference<>();
        List<MessageStackEntry> originalMessageStack = new ArrayList<>(messageV2.getMessage().getStack());
        Map<String, Object> originalCallStack =
                getOriginalCallStack(messageV2.getMessage().getContext().getHeaders().getStack());
        return setStacksToOriginalAndContextVariablesToEmptyMap(messageV2, originalMessageStack, originalCallStack)
                .flatMap(this::updateHeaders)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), im))
                .doOnSuccess(msg -> handleSpanInitiation(msg, operationInfoRef, operationRef, licensePlateRef))
                .flatMap(message -> wrapMetricInSingle(preProcess(message, mpfS3Helper), preProcessingTimer))
                .flatMap(intMessage -> handleMessageBase(intMessage, intMessage.getDecodedPayload()))
                .map(this::defaultActionType)
                .flatMap(deciderMessageReturn -> wrapMetricInSingle(postProcess(messageV2,
                        deciderMessageReturn, mpfS3Helper), postProcessingTimer))
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(this.moduleContext))
                .timeout(getHandlerExecutionTimeout(), TimeUnit.MILLISECONDS, Schedulers.io())
                .onErrorResumeNext(this::formatTimeoutError)
                .onErrorResumeNext(err ->
                        (StringUtils.isNotBlank(messageV2.getMessage().getTransactionObjectId())
                                ? buildTlContext(getBuilderType(), messageV2, S3ClientOwner.TRACELINK_TWF)
                                : Single.just(messageV2))
                                .flatMap(messageWithContext ->
                                        MPFErrorHandlingUtil.handleMessageError(
                                                messageWithContext,
                                                originalMessageStack,
                                                originalCallStack,
                                                moduleContext,
                                                disableTranslate,
                                                err,
                                                mpfS3Helper)))
                .doOnEvent((res, ex) -> {
                    if (operationRef.get() != null) {
                        endSpan(operationRef.get(), operationInfoRef.get(), ex);
                    }
                });
    }

    /**
     * Get outgoing message for sending a request. Allows for request to be created with an existing messageProcessingId
     *
     * @param mpfIntermediateMessage Intermediate Message
     * @param tlRequestMessage       Request Message
     * @param translateClient        Translate client
     * @param stack                  Stack
     * @param parentProcessingId     Parent Processing ID
     * @return Single of Message
     */
    @Override
    protected Single<Message> getOutgoingRequestMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                      TLRequestMessageV2 tlRequestMessage,
                                                      TranslateClient translateClient,
                                                      List<MessageStackEntry> stack, String parentProcessingId) {
        return Single.fromCallable(() -> Objects.nonNull(tlRequestMessage.getMessageOptions())
                        && tlRequestMessage.getMessageOptions().useOriginalMessageProcessingId())
                .flatMap(useOriginalMpId -> {
                    if (useOriginalMpId) {
                        return Json.convertValue(mpfIntermediateMessage.getDecodedPayload(),
                                EnvironmentManagerMpfErrorPayloadV2.class).toSingle()
                                .flatMap(errorPayload ->
                                        RequestMessageUtils.createRequestMessageWithId(
                                                mpfIntermediateMessage.getContextLogger(),
                                                tlRequestMessage,
                                                mpfIntermediateMessage.getUpdatedHeader(),
                                                disableTranslate
                                                        ? Optional.empty()
                                                        : Optional.of(translateClient),
                                                stack,
                                                mpfIntermediateMessage.getMessage().getTransactionObjectId(),
                                                errorPayload.getData().getMessageProcessingId(),
                                                parentProcessingId))
                                .map(message -> message.withCurrentRetryCount(mpfIntermediateMessage.getMessage()
                                        .getCurrentRetryCount()));
                    } else {
                        return super.getOutgoingRequestMessage(mpfIntermediateMessage, tlRequestMessage,
                                translateClient, stack, parentProcessingId);
                    }
                });
    }

    /**
     * Get FQN for error message handlers
     *
     * @return FQN(fullyQualifiedName)
     */
    @Override
    public String getFQN() {
        return isDefaultHandler || disableRouting() ? messageService : getPrefix() + messageService;
    }

    @Override
    public String getName() {
        return String.format("%s:%s", messageService, MPF_DECIDER_ERROR_MESSAGE_TYPE);
    }

    @Override
    public Completable preCommitHook(DnpContextRx dnpContextRx,
                                     List<Pair<String, String>> messageProcessingIdTypePairs) {
        return Completable.complete();
    }
}
