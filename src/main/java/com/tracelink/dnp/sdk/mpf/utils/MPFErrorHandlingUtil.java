/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLMessageErrorType;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.ErrorArguments;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageRequestDetail;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.impl.logging.LoggerFactory;
import io.vertx.core.tracelink.impl.launcher.commands.TLWatcher;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.reactivestreams.Publisher;

import javax.annotation.Nonnull;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.ACTIVITY_MESSAGE_SERVICE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.DECIDER_MESSAGE_SERVICE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.NOTIFICATION_MESSAGE_SERVICE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;

public class MPFErrorHandlingUtil {

    private static final Logger LOGGER = LoggerFactory.getLogger(TLWatcher.class);
    public static final String ERROR_MESSAGE_TYPE_LOGICAL_NAME = "ERROR-MESSAGE-TYPE";
    public static final String ERROR_MESSAGE_TYPE_VERSION = "v1";
    public static final String MPF_FACT_ERROR_MESSAGE_TYPE = "environment-manager:mpf-notification-error-message:v1";
    private static final Set<Class> RETRYABLE_EXCEPTIONS = getRetryableExceptions();
    public static final int DEFAULT_ERROR_CODE = 500;

    public static MPFInternalServerErrorException createMPFInternalServerError(@Nonnull Throwable throwable) {
        return new MPFInternalServerErrorException(throwable.getMessage(), throwable);
    }

    public static MPFInternalServerErrorException createMPFInternalServerError(String errMsg,
                                                                               @Nonnull Throwable throwable) {
        return new MPFInternalServerErrorException(errMsg, throwable);
    }

    public static String getErrorMessageTypeFQN(@Nonnull String appName) {
        return String.format("%s:%s:%s", appName, ERROR_MESSAGE_TYPE_LOGICAL_NAME, ERROR_MESSAGE_TYPE_VERSION);
    }

    /**
     * Get the FQN for the error response message type.
     *
     * @return FQN for the MPF error response message type.
     */
    public static String getMPFDeciderErrorMessageTypeFQN() {
        return StringUtils.joinWith(COLON_DELIMITER, MPF_DECIDER_ERROR_MESSAGE_TYPE, ERROR_MESSAGE_TYPE_VERSION);
    }

    /**
     * Create the corresponding DnpException according to the TLMessageErrorResponse
     *
     * @param errorResponse - TLMessageErrorResponse from the error message return
     * @return DnpException
     */
    public static DnpException createDnpExceptionFromTLMessageErrorResponse(TLMessageErrorResponse errorResponse) {

        if (errorResponse == null) {
            return new MPFBadRequestException("ErrorReturn has an empty ErrorResponse");
        }

        if (errorResponse.getType() == null) {
            return new MPFBadRequestException("ErrorReturn has an empty TLMessageErrorType");
        }

        int errCode = errorResponse.getErrorCode();

        if (errCode < 400 || errCode > 599) {
            return new MPFBadRequestException("Invalid code, error code must be in range of [400, 599]");
        }

        TLMessageErrorType errorType = errorResponse.getType();
        String errInfo = errorResponse.getErrorInfo();

        return new MessageProcessException(errInfo, errCode, errorType);
    }

    /**
     * A retry function to handle the retry logic for all different types of message handlers
     *
     * @param logger - context logger
     * @return A Publish to control retry or not
     * @deprecated This function has been deprecated. Please use the new mpfRetryFunctionV2
     */
    @Deprecated
    public static Function<Flowable<Throwable>, Publisher<?>> mpfRetryFunction(ContextLogger logger) {
        AtomicInteger counter = new AtomicInteger(1);
        return errors -> errors
                .flatMap(err -> {
                    logger.error("Failure response count:{} ex:{}",
                            counter.get(), err.getClass().getSimpleName());
                    if (MPFErrorHandlingUtil.shouldRetryMpfException(err, counter)) {
                        // Below can be easily changed to exponential retry if we want
                        return Flowable.timer(counter.get(), TimeUnit.MILLISECONDS);
                    } else {
                        return Flowable.error(err);
                    }
                });
    }

    @Deprecated
    public static boolean shouldRetryMpfException(Throwable throwable, AtomicInteger count) {
        return isRetryAbleMpfException(throwable)
                && count.incrementAndGet() <= EnvironmentUtils.getMessageRetries();
    }

    @Deprecated
    private static boolean isRetryAbleMpfException(Throwable throwable) {
        if (throwable instanceof MessageProcessException) {
            return ((MessageProcessException) throwable).getErrorType() == TLMessageErrorType.TRANSIENT_ERROR;
        }
        return false;
    }

    /**
     * Apply exponential backoff for encountered exceptions.
     *
     * @param logger ContextLogger
     * @return Publisher to control retry
     */
    public static Function<Flowable<Throwable>, Publisher<?>> mpfRetryFunctionV2(ContextLogger logger) {
        return errors -> {
            ExponentialRetryRx backoff = ExponentialRetryRx.builder()
                    .withExponentialDelay(EnvironmentUtils.getMessageBackoffMs(), 1.5)
                    .withMaximumRetryCount(EnvironmentUtils.getMessageRetries())
                    .withFailOnExceptionCheck(Throwable.class, MPFErrorHandlingUtil::shouldFailImmediately)
                    .build();
            return backoff.apply(errors);
        };
    }

    /**
     * Determine if the encountered exception should fail immediately or be retried.
     *
     * @param throwable Encountered Exception
     * @return True if the message should NOT be retried, else false
     */
    public static boolean shouldFailImmediately(Throwable throwable) {
        return !(throwable instanceof MPFRetryableException || isExceptionInRetryList(throwable));
    }

    /**
     * Compare exception against configured list of exceptions that should be retried.
     *
     * @param throwable Encountered Exception
     * @return true if exception is in the retry list, else false
     */
    private static boolean isExceptionInRetryList(Throwable throwable) {
        var exceptionFound = false;
        Class clazz = throwable.getClass();
        while (clazz != null) {
            if (RETRYABLE_EXCEPTIONS.contains(clazz)) {
                exceptionFound = true;
                break;
            }
            clazz = clazz.getSuperclass();
        }
        return exceptionFound;
    }

    /**
     * Validate the deciderMessage that returned by DeciderMessageReturnSuccess
     *
     * @param deciderMessage - deciderMessage from DeciderMessageReturnSuccess
     * @return Completable
     */
    public static Completable validateDeciderMessage(TLDeciderMessage deciderMessage) {
        if (deciderMessage == null) {
            return Completable.error(new MPFBadRequestException("deciderMessage is null"));
        } else if (StringUtils.isEmpty(deciderMessage.getMessageType())) {
            return Completable.error(new MPFBadRequestException("message type from deciderMessage is empty"));
        } else if (StringUtils.isEmpty(deciderMessage.getMessageService())) {
            return Completable.error(new MPFBadRequestException("message service from deciderMessage is empty"));
        } else if (deciderMessage.getPayload() == null) {
            return Completable.error(new MPFBadRequestException("payload from deciderMessage is empty"));
        }
        MPFConfigRetriever configRetriever = MPFConfigRetriever.getInstance();

        return configRetriever.getConfigForMessageType(deciderMessage.getMessageType())
                .flatMap(messageType -> configRetriever.getConfigForMessageService(deciderMessage.getMessageService()))
                .flatMapCompletable(messageService -> {
                    String messageServiceType = messageService.getMessageServiceType();
                    if (PropertiesUtils.isLocal()
                            || DECIDER_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)
                            || ACTIVITY_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)) {
                        return Completable.complete();
                    } else {

                        if (NOTIFICATION_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)) {
                            String errMsg = "decider message can't send message to notification message service, "
                                    + "please use facts";
                            return Completable.error(new MPFBadRequestException(errMsg));
                        } else {
                            String errMsg = String.format("Invalid message service type: %s", messageServiceType);
                            return Completable.error(new MPFInternalServerErrorException(errMsg));
                        }
                    }
                });
    }

    /**
     * Validate start message processing request
     *
     * @param messageType    - message type
     * @param messageService - destination message service
     * @param payload        - payload
     * @return Completable
     */
    public static Completable validateStartMessageProcessingRequest(String messageType, String messageService,
                                                                    TLObject payload) {

        if (StringUtils.isEmpty(messageType) || StringUtils.isEmpty(messageService)) {
            String errMsg = String.format("Empty messageType: %s or messageService: %s", messageType, messageService);
            return Completable.error(new MPFBadRequestException(errMsg));
        } else if (payload == null) {
            return Completable.error(new MPFBadRequestException("empty payload"));
        }

        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return mpfConfigRetriever.getConfigForMessageType(messageType)
                .flatMap(existedMessageType -> mpfConfigRetriever.getConfigForMessageService(messageService))
                .flatMapCompletable(existedMessageService -> {
                    String messageServiceType = existedMessageService.getMessageServiceType();
                    if (!PropertiesUtils.isLocal()
                            && !DECIDER_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)) {
                        String errMsg = String.format("Message service to start message processing: %s is not valid, "
                                + "should be decider message service", messageServiceType);
                        return Completable.error(new MPFBadRequestException(errMsg));
                    } else {
                        return Completable.complete();
                    }
                });
    }

    /**
     * Validate the submit message timer request
     *
     * @param messageType    Message type
     * @param timerName      Name of the message timer
     * @param payload        Payload
     * @param msUntilExecute Time in milliseconds until timer executes
     * @return Completable
     */
    static Completable validateSubmitMessageTimerRequest(String messageType, String timerName, TLObject payload,
                                                         long msUntilExecute) {
        return MessageTimerUtils.validateTimer(timerName, msUntilExecute)
                .andThen(Completable.defer(() -> validatePublishFactRequest(messageType, payload)));
    }

    /**
     * Validate the publish fact request
     *
     * @param messageType - message type
     * @param payload     - payload
     * @return Completable
     */
    public static Completable validatePublishFactRequest(String messageType, TLObject payload) {
        if (StringUtils.isEmpty(messageType)) {
            String errMsg = String.format("Empty messageType: %s", messageType);
            return Completable.error(new MPFBadRequestException(errMsg));

        } else if (payload == null) {
            return Completable.error(new MPFBadRequestException("Empty payload"));

        }
        return MPFConfigRetriever.getInstance()
                .getConfigForMessageType(messageType)
                .ignoreElement();
    }

    public static boolean isErrorMessageType(String messageType, String appName) {
        return messageType != null && messageType.equals(getErrorMessageTypeFQN(appName));
    }

    /**
     * Get the set of exception Classes that will be used to determine if an exception should be retried or not.
     *
     * @return Set of Exception Classes that should be retried when encountered.
     */
    private static Set<Class> getRetryableExceptions() {
        return EnvironmentUtils.getMpfRetryableExceptions().stream()
                .map(MPFErrorHandlingUtil::getClassFromString)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toSet());
    }

    /**
     * Get a java Class from a string canonical class name.
     *
     * @param className Class name to get java Class from
     * @return Optional Class
     */
    private static Optional<Class> getClassFromString(String className) {
        Optional<Class> clazz = Optional.empty();
        try {
            clazz = Optional.of(Class.forName(className));
        } catch (ClassNotFoundException e) {
            LOGGER.error(String.format("ClassNotFoundException encountered creating class from className: <%s> "
                    + "This class will not be added to the MPF_RETRYABLE_EXCEPTIONS list", className), e);
        }
        return clazz;
    }

    /**
     * Handle error caused when a decider or activity is processing a message. Creates an error message to be published
     * back to the calling message service, if one exists, else propagates the error.
     *
     * @param messageV2                  Message that caused the error
     * @param messageInErrorMessageStack Message stack of the message that failed
     * @param disableTranslate           Disable translate for handler
     * @param err                        encountered Throwable
     * @param mpfS3Helper                MPF s3 helper
     * @param mpfS3Client                MPF s3 client
     * @return Error message to be published or Single error of the passed in Throwable.
     */
    public static Single<List<MPFPayloadBase>> handleMessageError(MPFIntermediateMessageV2 messageV2,
                                                                  List<MessageStackEntry> messageInErrorMessageStack,
                                                                  boolean disableTranslate, Throwable err,
                                                                  MPFS3Helper mpfS3Helper, MPFS3Client mpfS3Client) {
        messageV2.getContext().log().info("Handling error from message with id: {}",
                messageV2.getMessage().getMessageProcessingId());
        Message messageInError = messageV2.getMessage().withStack(messageInErrorMessageStack);
        int currentRetryCount = messageInError.getCurrentRetryCount() + 1;
        if (messageInError.getMessageClass().isRequest && CollectionUtils.isNotEmpty(messageInError.getStack())) {
            String messageService = messageInError.getStack().get(messageInError.getStack().size() - 1)
                    .getMessageService();
            messageV2.getContext().log().error("In pod error retries exceeded for request message with "
                            + "messageProcessingId: {} exception class: {}, and exception message: {}. Error "
                            + "Message will be sent to message service: {} for retry number: {}",
                    messageInError.getMessageProcessingId(),
                    err.getClass(),
                    err.getMessage(),
                    messageService,
                    currentRetryCount,
                    err);
            return createMpfErrorMessage(messageV2.getContext().log(),
                    messageService,
                    messageInError,
                    messageV2.getUpdatedHeader(),
                    getTranslateClient(messageV2, disableTranslate),
                    currentRetryCount,
                    messageInError.createMessageRequestDetailForSelf(),
                    err)
                    .map(message -> (MPFPayloadBase) message)
                    .map(List::of);
        } else if (messageInError.getMessageClass().isResponse
                || messageInError.getMessageClass() == MPFMessageClass.ERROR_RESPONSE) {
            return handleResponseError(messageV2, err, disableTranslate, mpfS3Helper, mpfS3Client);
        } else {
            return Single.error(err);
        }
    }

    /**
     * Handle Error from Error handler. If there is a parent of the decider service for this handler,
     * sent an error response message upstream to indicate the nested workflow ended in error.
     *
     * @param messageV2        Message processed by error handler
     * @param err              Encountered error
     * @param disableTranslate Disable translate for handler
     * @param mpfS3Helper      MPF s3 helper
     * @param mpfS3Client      MPF s3 client
     * @return Single List of a single error response message
     */
    private static Single<List<MPFPayloadBase>> handleResponseError(MPFIntermediateMessageV2 messageV2,
                                                                    Throwable err, boolean disableTranslate,
                                                                    MPFS3Helper mpfS3Helper, MPFS3Client mpfS3Client) {
        messageV2.getContextLogger()
                .debug(() -> "Found messageInError with messageProcessingId "
                        + messageV2.getMessage().getMessageProcessingId());
        if (CollectionUtils.isEmpty(messageV2.getMessage().getStack())) {
            messageV2.getContextLogger()
                    .warn("Message with messageProcessingID {} does not have a "
                                    + "stack. Something must have gone wrong",
                            messageV2.getMessage().getMessageProcessingId());
            return Single.error(err);
        } else {
            return getAndUpdateParentMessage(messageV2, err, disableTranslate, mpfS3Helper, mpfS3Client);
        }
    }

    /**
     * Get the parent message from s3 and update its history and childList.
     *
     * @param messageV2        Intermediate message
     * @param err              Encountered error
     * @param disableTranslate Disable translate for handler
     * @param mpfS3Helper      MPF s3 helper
     * @param mpfS3Client      MPF s3 client
     * @return Single List of a single error response message
     */
    private static Single<List<MPFPayloadBase>> getAndUpdateParentMessage(MPFIntermediateMessageV2 messageV2,
                                                                          Throwable err, boolean disableTranslate,
                                                                          MPFS3Helper mpfS3Helper,
                                                                          MPFS3Client mpfS3Client) {
        MessageStackEntry parentMessageEntry = messageV2.getMessage().getStack()
                .get(messageV2.getMessage().getStack().size() - 1);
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
                                + " encountered errors with downstream requests/responses. Notifying parent "
                                + "messageService: " + messageService + ". If the error is retryable, it will "
                                + "be wrapped with a non-retryable MPFException. Errors encountered were:", err);

                        Single<Optional<TranslateClient>> translateClientSingle =
                                Single.just(getTranslateClient(messageV2, disableTranslate));
                        return translateClientSingle
                                .flatMap(translateClient -> createMpfErrorMessage(messageV2.getContextLogger(),
                                        messageService,
                                        parentMessage,
                                        messageV2.getUpdatedHeader(),
                                        translateClient,
                                        parentMessage.getCurrentRetryCount() + 1,
                                        parentMessage.createMessageRequestDetailForSelf(),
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
     * Get the payload for the system defined error message.
     *
     * @param message           Message that caused error
     * @param messageError      Object containing error info
     * @param currentRetryCount Current retry count
     * @return Error message payload
     */
    private static EnvironmentManagerMpfErrorPayloadV1 getMPFErrorPayload(Message message, MessageError messageError,
                                                                          int currentRetryCount) {
        return new EnvironmentManagerMpfErrorPayloadV1()
                .withData(new Data().withInitiatingMessageType(message.getMessageType())
                        .withInitiatingMessageService(message.getMessageService())
                        .withInitiatingPayload(message.getPayload())
                        .withErrorMessage(messageError.getErrorMessage())
                        .withExceptionClass(messageError.getExceptionClass())
                        .withErrorArgs(getArgumentsList(messageError.getErrorArgs()))
                        .withErrorCode(messageError.getErrorCode())
                        .withErrorLocalizationKey(messageError.getErrorLocalizationKey())
                        .withInitiatingStepName(message.getStepName())
                        .withFailedAtTime(MessageUtils.getTimeNow())
                        .withCurrentRetryCount(currentRetryCount)
                        .withMessageProcessingId(message.getMessageProcessingId())
                        .withMessageProcessingStartedTime(message.getMessageProcessingStartedTime())
                        .withProcessNetworkId(message.getContext().getHeaders().getProcessNetworkId()));
    }

    /**
     * Get a list of ErrorArguments objects from the Error Arguments map.
     *
     * @param errorArgs Map to convert to list of objects
     * @return List of ErrorArguments
     */
    private static List<ErrorArguments> getArgumentsList(Map<String, String> errorArgs) {
        return errorArgs.entrySet().stream()
                .map(entry -> new ErrorArguments().withKey(entry.getKey()).withValue(entry.getValue()))
                .collect(Collectors.toList());
    }

    /**
     * Get the optional translate client based on handlers disableTranslate flag
     *
     * @param messageV2        Intermediate Message V2
     * @param disableTranslate is translate enabled or disabled
     * @return Optional of translate client
     */
    public static Optional<TranslateClient> getTranslateClient(MPFIntermediateMessageV2 messageV2,
                                                               boolean disableTranslate) {
        Optional<TranslateClient> translateClient;
        if (disableTranslate) {
            translateClient = Optional.empty();
        } else {
            translateClient = Optional.of(messageV2.getContext() instanceof DnpContextRx
                    ? ((DnpContextRx) messageV2.getContext()).translate()
                    : ((DnpContextJs) messageV2.getContext()).translate());
        }
        return translateClient;
    }

    /**
     * Return given exception wrapped as non-retryable exception with MPFException if the error would be retryable.
     *
     * @param err Exception to wrap as a non-retryable exception if needed.
     * @return Non-retryable exception. Either the original error or wrapped with MPFException
     */
    private static Throwable wrapErrorWithMPFException(Throwable err) {
        Throwable error = err;
        if (!shouldFailImmediately(err)) {
            int errorCode = 500;
            Map<String, String> errorArgs = new HashMap<>();
            if (err instanceof MPFException) {
                errorCode = ((MPFException) err).getErrorCode();
                errorArgs = ((MPFException) err).getErrorArgs();
            }
            error = new MPFException(errorArgs, errorCode).initCause(err);
        }
        return error;
    }

    /**
     * Creates the error message to be published back to the calling message service.
     *
     * @param logger               ContextLogger
     * @param messageService       Message Service
     * @param messageInError       Message that errored
     * @param updatedHeader        Internal headers updated for response message
     * @param translateClient      Translate Client
     * @param currentRetryCount    Current retry iteration to publish error message for
     * @param messageRequestDetail Details of request message corresponding to response message being created.
     * @param error                Throwable error encountered
     * @return Single Message
     */
    public static Single<Message> createMpfErrorMessage(ContextLogger logger, String messageService,
                                                        Message messageInError,
                                                        HeadersInternalRequestHeaderV2 updatedHeader,
                                                        Optional<TranslateClient> translateClient,
                                                        int currentRetryCount,
                                                        MessageRequestDetail messageRequestDetail, Throwable error) {
        return createMpfErrorResponseMessage(logger, messageService, messageInError.getPayload(), messageInError,
                updatedHeader, translateClient, currentRetryCount, messageRequestDetail, error);
    }

    /**
     * Creates the error message to be published back to the configured dead letter queue (DLQ).
     * As messages being sent to the DLQ will not be uploaded to S3, the initiatingPayload field of the error payload
     * will be removed to reduce the size of the kafka message.
     *
     * @param logger         ContextLogger
     * @param messageInError Message that errored
     * @param error          Throwable error encountered
     * @return Single Message
     */
    public static Single<Message> createMpfErrorMessageForDLQ(ContextLogger logger,
                                                              Message messageInError,
                                                              Throwable error) {
        Single<Message> errorMessage;
        if (messageInError.getMessageClass() == MPFMessageClass.FACT) {
            errorMessage = createMpfErrorFactMessage(logger, messageInError, Optional.empty(), error);
        } else if (messageInError.getMessageClass() == MPFMessageClass.ERROR_RESPONSE) {
            errorMessage = Single.just(messageInError.clone())
                    .map(errMessage -> {
                        EnvironmentManagerMpfErrorPayloadV1 errorPayload = Json.decodeValue(messageInError.getPayload(),
                                EnvironmentManagerMpfErrorPayloadV1.class).get();
                        errorPayload.getData().setInitiatingPayload(null);
                        return (Message) errMessage.withPayload(Json.encode(errorPayload).get());
                    }).onErrorReturn(err -> {
                        logger.warn("Failed to update the error message payload before sending it to the DLQ for "
                                + "message with id " + messageInError.getMessageProcessingId());
                        return messageInError;
                    });
        } else {
            // DLQ message will only be saved to kafka and will null out the initating payload and s3 details to meet
            // kafka record limit
            errorMessage = createMpfErrorResponseMessage(logger, messageInError.getMessageService(), null,
                    messageInError, messageInError.getContext().getHeaders(), Optional.empty(), 0, null, error);
        }
        return errorMessage;
    }

    /**
     * Creates the error message to be published to the given message service.
     *
     * @param logger               ContextLogger
     * @param messageService       Message Service to send error message to.
     * @param initiatingPayload    Value to populate the initiatingPayload field of the error payload.
     * @param messageInError       Message that errored
     * @param updatedHeader        Internal headers updated for response message
     * @param translateClient      Translate Client
     * @param currentRetryCount    Current retry iteration to publish error message for
     * @param messageRequestDetail Details of request message corresponding to the response message being created.
     * @param error                Throwable error encountered
     * @return Single Message
     */
    private static Single<Message> createMpfErrorResponseMessage(ContextLogger logger, String messageService,
                                                                 String initiatingPayload, Message messageInError,
                                                                 HeadersInternalRequestHeaderV2 updatedHeader,
                                                                 Optional<TranslateClient> translateClient,
                                                                 int currentRetryCount,
                                                                 MessageRequestDetail messageRequestDetail,
                                                                 Throwable error) {
        MessageError messageError = getMessageError(error);
        EnvironmentManagerMpfErrorPayloadV1 errorPayload =
                getMPFErrorPayload(messageInError, messageError, currentRetryCount);
        errorPayload.getData().setInitiatingPayload(initiatingPayload);
        return MessageUtils.getMessageType(getMPFDeciderErrorMessageTypeFQN())
                .map(redisMessageType -> {
                    Message message = MessageUtils.createResponseMessage(logger,
                                    MPF_DECIDER_ERROR_MESSAGE_TYPE, messageService,
                                    errorPayload, updatedHeader,
                                    redisMessageType, messageInError.getMessageProcessingId(),
                                    messageInError.getMessageProcessingStartedTime(),
                                    messageInError.determineS3MessageKey(), translateClient, messageInError.getStack(),
                                    messageRequestDetail)
                            .withRetrialConfiguration(messageInError.getRetrialConfiguration())
                            .withCurrentRetryCount(currentRetryCount)
                            .withMessageError(messageError);
                    return (Message) message.withS3Details(messageInError.getS3Details()
                                    .withRequestDetails(message.getS3Details().getRequestDetails()))
                            .withStepName(messageInError.getStepName());
                });
    }

    /**
     * Creates the fact error message to be published to the DLQ for a failed fact message
     *
     * @param logger          ContextLogger
     * @param messageInError  Message that errored
     * @param translateClient Translate Client
     * @param error           Throwable error encountered
     * @return Single of a fact error Message
     */
    private static Single<Message> createMpfErrorFactMessage(ContextLogger logger, Message messageInError,
                                                             Optional<TranslateClient> translateClient,
                                                             Throwable error) {
        MessageError messageError = getMessageError(error);
        EnvironmentManagerMpfErrorPayloadV1 errorPayload =
                getMPFErrorPayload(messageInError, messageError, 0);
        errorPayload.getData().setInitiatingPayload(null);
        return NotificationMessageUtils.createFactMessage(logger, MPF_FACT_ERROR_MESSAGE_TYPE, errorPayload,
                        messageInError.getContext().getHeaders(), translateClient)
                .map(message -> (Message) message.withMessageError(messageError)
                        .withStepName(messageInError.getStepName()));
    }

    /**
     * Get MessageError object from Throwable.
     *
     * @param err Throwable to build from
     * @return MessageError obj
     */
    public static MessageError getMessageError(Throwable err) {
        MessageError messageError = new MessageError()
                .withErrorMessage(err.getMessage())
                .withIsRetryableError(!shouldFailImmediately(err))
                .withExceptionClass(err.getClass().getCanonicalName())
                .withErrorLocalizationKey("")
                .withErrorCode(Integer.toString(DEFAULT_ERROR_CODE));
        messageError.setTime(Instant.now().toEpochMilli());

        if (err instanceof DnpException) {
            DnpException dnpException = (DnpException) err;
            messageError.withErrorArgs(dnpException.getErrorArgs())
                    .withErrorLocalizationKey(dnpException.getResourceKey());
            if (err instanceof MPFException) {
                MPFException mpfException = (MPFException) err;
                messageError.setErrorCode(Integer.toString(mpfException.getErrorCode()));
            }
        }
        return messageError;
    }
}
