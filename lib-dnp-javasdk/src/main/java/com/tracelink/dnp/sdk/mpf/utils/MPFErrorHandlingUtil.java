/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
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
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.ErrorArguments;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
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
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.getOriginatingTLRegionFromStack;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.isForwardingOutboundMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.unwrapMessageIfOutbound;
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
     * @param messageOptions Object containing message configuration options
     * @param logger         Context Logger
     * @return Completable
     */
    static Completable validateSubmitMessageTimerRequest(String messageType, String timerName, TLObject payload,
                                                         long msUntilExecute, MessageOptions messageOptions,
                                                         ContextLogger logger) {
        return MessageTimerUtils.validateTimer(timerName, msUntilExecute)
                .andThen(Single.fromCallable(() -> MultiRegionMessageUtils.getDestinationTLRegion(messageOptions)))
                .flatMapCompletable(destinationRegion -> destinationRegion.isEmpty()
                        ? Completable.complete() : validateDestinationRegion(messageOptions, logger))
                .andThen(Completable.defer(() -> validatePublishFactRequest(messageType, payload)));
    }

    private static Completable validateDestinationRegion(MessageOptions messageOptions, ContextLogger logger) {
        return MultiRegionMessageUtils.getAvailableTLRegions(logger)
                .flatMapCompletable(regions -> Completable.fromAction(() ->
                        MessageUtils.validateMessageOptions(messageOptions, regions, logger)));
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
     * @param moduleContext              Module context for handler
     * @param disableTranslate           Disable translate for handler
     * @param err                        encountered Throwable
     * @param mpfS3Helper                MPF s3 helper
     * @param mpfS3Client                MPF s3 client
     * @return Error message to be published or Single error of the passed in Throwable.
     */
    public static Single<List<MPFPayloadBase>> handleMessageError(MPFIntermediateMessageV2 messageV2,
                                                                  List<MessageStackEntry> messageInErrorMessageStack,
                                                                  ModuleContext moduleContext,
                                                                  boolean disableTranslate, Throwable err,
                                                                  MPFS3Helper mpfS3Helper, MPFS3Client mpfS3Client) {
        return Single.fromCallable(() -> {
            messageV2.getContextLogger().info("Handling error from message with id: {}",
                    messageV2.getMessage().getMessageProcessingId(), err);
            return messageV2.getMessage().withStack(messageInErrorMessageStack);
        }).flatMap(messageInError -> unwrapMessageIfOutbound(messageInError, mpfS3Client, messageV2.getContextLogger()))
        .flatMap(messageInError -> {
            if (messageInError.getMessageClass().isRequest && CollectionUtils.isNotEmpty(messageInError.getStack())) {
                return handleRequestError(messageV2, messageInError, err, disableTranslate, mpfS3Helper, mpfS3Client);
            } else if (DeciderMessageUtils.isResponseOrErrorMessageClass(messageInError.getMessageClass())) {
                return handleResponseError(messageV2, messageInError, err, disableTranslate, mpfS3Helper, mpfS3Client);
            } else {
                return Single.error(err);
            }
        }).flatMap(errorResponseMessage -> MessageUtils.updateMessagePayloadForOutgoingMessage(errorResponseMessage,
                        messageV2.getContext(), mpfS3Helper, mpfS3Client))
                .map(errorResponseMessage -> {
                    Message message = MultiRegionMessageUtils.setMessageTLRegionsIfNeeded(errorResponseMessage,
                            messageV2.getMessage().getDestinationTLRegion());
                    messageV2.getContextLogger().debug("Handling error from message with originating region {} and "
                                    + "destination region {}", message.getOriginatingTLRegion(),
                            message.getDestinationTLRegion());
                    return message;
                })
                .flatMap(errorResponseMessage -> {
                    if (MultiRegionMessageUtils
                            .isOutgoingMessageMultiRegion(errorResponseMessage)) {
                        messageV2.getContextLogger().debug("Message is multi-region, copying pre-signed urls"
                                + "to transfer bucket and updating the payload with new URI.");
                        return handleErrorPayloadUpdate(messageV2, errorResponseMessage, moduleContext,
                                disableTranslate, mpfS3Helper, mpfS3Client);
                    } else {
                        messageV2.getContextLogger().debug("Message is not multi-region, no updates"
                                + "to pre-signed urls and payload needed.");
                        return Single.just(errorResponseMessage);
                    }
                })
                .map(errorResponseMessage ->  setOriginatingRegionForOutboundErrorResponse(errorResponseMessage,
                        messageV2.getMessage()))
                .map(message -> message)
                .map(List::of);
    }

    /**
     * For failed outbound request messages that are sending the error response, set the originating region to be the
     * intended destination region of the multi-region message the outbound message wrapped.
     *
     * @param errorResponseMessage Outgoing error response message to update.
     * @param failedMessage        Failed incoming message
     * @return Error response message with updated originating region if the failed message was an outbound request.
     */
    private static Message setOriginatingRegionForOutboundErrorResponse(Message errorResponseMessage,
                                                                        Message failedMessage) {
        if (errorResponseMessage.getMessageClass().equals(MPFMessageClass.ERROR_RESPONSE)
                && failedMessage.getPayloadSchemaName().startsWith(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX)) {
            String initiatingDestinationRegion = Json.IMPL.decodeValueRelaxed(failedMessage.getPayload(),
                            ForwardingOutboundMpfMessageV1.class)
                    .map(outboundMpfMessageV1 -> outboundMpfMessageV1.getData().getDestinationTLRegion())
                    .orElse(errorResponseMessage.getOriginatingTLRegion());
            errorResponseMessage.setOriginatingTLRegion(initiatingDestinationRegion);
        }
        return errorResponseMessage;
    }

    /**
     * Copies presignedUrl files to transfer bucket and updates initiating payload with new URI.
     *
     *
     * @param messageV2             intermediateMessage to use
     * @param errorResponseMessage  error message to update
     * @param moduleContext         module context to use
     * @param disableTranslate      true is translate is disabled
     * @param mpfS3Helper           s3 helper to use
     * @param mpfS3Client           s3 client to use
     * @return Single of the updated message.
     */
    private static Single<Message> handleErrorPayloadUpdate(MPFIntermediateMessageV2 messageV2,
                                                            Message errorResponseMessage,
                                                            ModuleContext moduleContext,
                                                            boolean disableTranslate,
                                                            MPFS3Helper mpfS3Helper,
                                                            MPFS3Client mpfS3Client) {
        return MultiRegionMessageUtils.createOutboundMessage(
                        errorResponseMessage, moduleContext, messageV2.getContextLogger(),
                        MPFErrorHandlingUtil.getTranslateClient(messageV2, disableTranslate),
                        mpfS3Helper, mpfS3Client)
                .flatMap(outboundMessage -> RequestMessageUtils.saveMessageToHistory(
                        errorResponseMessage, outboundMessage, mpfS3Helper, mpfS3Client, messageV2.getContextLogger())
                        .toSingleDefault(outboundMessage));
    }

    /**
     * Handle error caused when a decider or activity is processing a request message. Creates an error message to be
     * published back to the calling message service, if one exists, else propagates the error.
     *
     * @param messageV2        Intermediate message that caused the error
     * @param messageInError   Message to create error response for
     * @param err              encountered Throwable
     * @param disableTranslate disable translate for the handler
     * @param mpfS3Helper      helper for s3 ops
     * @param mpfS3Client      MPF S3 client
     * @return Single error message to be published or Single error of the passed in Throwable.
     */
    private static Single<Message> handleRequestError(MPFIntermediateMessageV2 messageV2,
                                                      Message messageInError,
                                                      Throwable err, boolean disableTranslate,
                                                      MPFS3Helper mpfS3Helper, MPFS3Client mpfS3Client) {
        return Single.fromCallable(() -> messageInError.getCurrentRetryCount() + 1)
                .flatMap(currentRetryCount -> {
                    String messageService = MessageUtils.getMessageServiceFromStack(messageInError);
                    messageV2.getContextLogger().error("In pod error retries exceeded for request message with "
                                    + "messageProcessingId: {} exception class: {}, and exception message: {}. Error "
                                    + "Message will be sent to message service: {} for retry number: {}",
                            messageInError.getMessageProcessingId(),
                            err.getClass(),
                            err.getMessage(),
                            messageService,
                            currentRetryCount,
                            err);
                    return mpfS3Helper.getAndDecodeS3File(messageInError.determineS3MessageKey(), mpfS3Client,
                                    messageV2.getContextLogger())
                            .onErrorReturn(readErr -> {
                                messageV2.getContextLogger().warn("Failed to read latest s3Details for message"
                                        + " with id " + messageInError.determineS3MessageKey()
                                        + ", using s3Details from the version that failed.", readErr);
                                return messageInError;
                            }).flatMap(latestMessage ->
                                    MPFErrorHandlingUtil.createMpfErrorMessage(messageV2.getContextLogger(),
                                            messageService, messageInError, messageInError, latestMessage,
                                            MPFErrorHandlingUtil.getTranslateClient(messageV2, disableTranslate),
                                            currentRetryCount, err));
                });
    }

    /**
     * Handle Error from Error handler. If there is a parent of the decider service for this handler,
     * sent an error response message upstream to indicate the nested workflow ended in error.
     *
     * @param messageV2        Intermediate message processed that failed
     * @param message          Message that failed or message wrapped by outbound message which failed.
     * @param err              Encountered error
     * @param disableTranslate Disable translate for handler
     * @param mpfS3Helper      MPF s3 helper
     * @param mpfS3Client      MPF s3 client
     * @return Single error response message
     */
    private static Single<Message> handleResponseError(MPFIntermediateMessageV2 messageV2, Message message,
                                                       Throwable err, boolean disableTranslate,
                                                       MPFS3Helper mpfS3Helper, MPFS3Client mpfS3Client) {
        return Single.fromCallable(() -> {
            messageV2.getContextLogger()
                    .debug(() -> "Found messageInError with messageProcessingId "
                            + messageV2.getMessage().getMessageProcessingId());
            return CollectionUtils.isEmpty(messageV2.getMessage().getStack());
        }).flatMap(stackIsEmpty -> {
            if (stackIsEmpty) {
                messageV2.getContextLogger()
                        .warn("Message with messageProcessingID {} does not have a "
                                        + "stack. Something must have gone wrong",
                                messageV2.getMessage().getMessageProcessingId());
                return Single.error(err);
            } else if (isForwardingOutboundMessage(messageV2.getMessage())) {
                return handleOutboundErrorForResponse(messageV2, message, err, disableTranslate, mpfS3Helper,
                        mpfS3Client);
            } else {
                return getAndUpdateParentMessage(messageV2, err, disableTranslate, mpfS3Helper, mpfS3Client);
            }
        });
    }

    /**
     * Handle error for an outbound message wrapping a response message by submitting timer for retry.
     *
     * @param messageV2        Intermediate message processed that failed
     * @param message          Message that failed or message wrapped by outbound message which failed.
     * @param err              Encountered error
     * @param disableTranslate Disable translate for handler
     * @param mpfS3Helper      MPF s3 helper
     * @param mpfS3Client      MPF s3 client
     * @return Single timer message for retry or single error if retries exhausted.
     */
    private static Single<Message> handleOutboundErrorForResponse(MPFIntermediateMessageV2 messageV2, Message message,
                                                                  Throwable err, boolean disableTranslate,
                                                                  MPFS3Helper mpfS3Helper, MPFS3Client mpfS3Client) {
        return Single.fromCallable(() -> messageV2.getMessage().getCurrentRetryCount() + 1)
                .flatMap(currentRetryCount -> {
                    int maxRetryCount = messageV2.getMessage().getRetrialConfiguration().getMaxRetryCount();

                    if (currentRetryCount > maxRetryCount) {
                        messageV2.getContextLogger().error("Outbound request message with messageProcessingId "
                                + messageV2.getMessage().getMessageProcessingId() + " and multi-region response "
                                + "messageProcessingId " + message.getMessageProcessingId()
                                + " has encountered an error and has exceeded the maxRetryCount " + maxRetryCount, err);
                        return Single.error(err);
                    } else {
                        messageV2.getMessage().setCurrentRetryCount(currentRetryCount);
                        long waitIntervalSecs = messageV2.getMessage().getRetrialConfiguration()
                                .getParkBackOffInSeconds() * 2 * currentRetryCount;
                        messageV2.getContextLogger().error("Encountered error while processing forwarding outbound "
                                + "request message for a multi-region response message with id: "
                                + message.getMessageProcessingId()
                                + ". Will submit an MPF timer to replay the outbound request message for retry number "
                                + currentRetryCount + " with wait interval " + waitIntervalSecs + " seconds.");
                        // Create timer message for replay
                        return updateMessagePayloadForOutboundRequestRetry(messageV2, message, mpfS3Helper, mpfS3Client)
                                .flatMap(updatedMessage -> createTimerMessageForOutboundRequestReplay(messageV2,
                                        waitIntervalSecs, disableTranslate));
                    }
                });
    }

    /**
     * Update message payload pre-signed urls for outbound request message to retry
     *
     * @param outboundIntermediateMessage Failed incoming outbound intermediate message to retry
     * @param multiRegionResponseMessage  Multi-region response message wrapped by the outbound message
     * @param mpfS3Helper                 Helper for s3 ops
     * @return Outbound message with payload updated for pre-signed urls
     */
    private static Single<Message> updateMessagePayloadForOutboundRequestRetry(
            MPFIntermediateMessageV2 outboundIntermediateMessage, Message multiRegionResponseMessage,
            MPFS3Helper mpfS3Helper, MPFS3Client mpfS3Client) {
        return MessageUtils.getPayloadToUpdateForOutgoingMessage(multiRegionResponseMessage)
                .flatMap(payloadToUpdateAndSchemaName -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(getEventClient(outboundIntermediateMessage.getContext()),
                                payloadToUpdateAndSchemaName.getRight())
                        .flatMapCompletable(urlFields -> mpfS3Helper.copyPresignedUrlsToMPFS3Location(urlFields,
                                payloadToUpdateAndSchemaName.getLeft(), payloadToUpdateAndSchemaName.getRight(),
                                multiRegionResponseMessage, mpfS3Client,
                                outboundIntermediateMessage.getContextLogger()))
                        .andThen(Single.defer(() -> Json.encode(payloadToUpdateAndSchemaName.getLeft()).toSingle()))
                        .flatMap(updatedInnerPayload -> MessageUtils.getUpdatedPayloadForForwardingMessage(
                                outboundIntermediateMessage.getMessage().getPayload(),
                                outboundIntermediateMessage.getMessage().getPayloadSchemaName(), updatedInnerPayload,
                                mpfS3Client, outboundIntermediateMessage.getContextLogger())))
                .map(updatedForwardingPayload ->
                        outboundIntermediateMessage.getMessage().withPayload(updatedForwardingPayload))
                .doOnError(err -> outboundIntermediateMessage.getContextLogger().error("Failed to copy presigned "
                        + "urls for outgoing message with id "
                        + outboundIntermediateMessage.getMessage().getS3MessageKey(), err));
    }

    /**
     * Create timer message to retry sending an outbound request for a multi-region response message.
     *
     * @param messageV2        Failed incoming message
     * @param waitIntervalSecs Time interval for retry timer to wait before executing
     * @param disableTranslate Disable translate for handler
     * @return Submit timer message to create MPF timer to replay outbound request message.
     */
    private static Single<Message> createTimerMessageForOutboundRequestReplay(MPFIntermediateMessageV2 messageV2,
                                                                              long waitIntervalSecs,
                                                                              boolean disableTranslate) {
        Message message = messageV2.getMessage();
        return MessageTimerUtils.createTimerMessage(messageV2, message.getPayload(), message.getMessageType(),
                message.getMessageService(),
                MessageTimerUtils.createTimerNameForRetry(message.getMessageProcessingId()),
                waitIntervalSecs * 1000, message.getStack(), getTranslateClient(messageV2.getContext()),
                disableTranslate, messageV2.getContextLogger(), 0, null,
                new MessageOptions().withRetrialConfiguration(message.getRetrialConfiguration()));
    }

    /**
     * Get the parent message from s3 and update its history and childList.
     *
     * @param messageV2        Intermediate message
     * @param err              Encountered error
     * @param disableTranslate Disable translate for handler
     * @param mpfS3Helper      MPF s3 helper
     * @param mpfS3Client      MPF s3 client
     * @return Single error response message
     */
    private static Single<Message> getAndUpdateParentMessage(MPFIntermediateMessageV2 messageV2,
                                                                          Throwable err, boolean disableTranslate,
                                                                          MPFS3Helper mpfS3Helper,
                                                                          MPFS3Client mpfS3Client) {
        return Single.fromCallable(() -> MessageUtils.getLatestMessageStackEntry(messageV2.getMessage()))
                .flatMap(parentMessageEntry -> mpfS3Helper.getAndDecodeS3File(parentMessageEntry,
                                messageV2.getUpdatedHeader(), true, mpfS3Client, messageV2.getContextLogger())
                        .flatMap(latestParentMessage -> (StringUtils.isBlank(parentMessageEntry.getS3VersionId())
                                || latestParentMessage.getS3VersionId().equals(parentMessageEntry.getS3VersionId())
                                ? Single.just(latestParentMessage)
                                : mpfS3Helper.getAndDecodeS3File(parentMessageEntry,
                                messageV2.getUpdatedHeader(), false, mpfS3Client,
                                messageV2.getContextLogger()))
                                .flatMap(originalParentMessage ->
                                        createMpfErrorMessageForFailedResponse(messageV2, originalParentMessage,
                                                latestParentMessage, err, disableTranslate)
                                ))
                        .onErrorResumeNext(s3Err -> {
                            if (!s3Err.equals(err)) {
                                messageV2.getContextLogger()
                                        .error("Error encountered getting and updating the message that triggered the "
                                                + "initial error with messageProcessingId: "
                                                + parentMessageEntry.getMessageProcessingId(), s3Err);
                            }
                            return Single.error(err);
                        }));
    }

    /**
     * Create the Mpf error response message for a failed response message.
     *
     * @param messageV2              Intermediate message
     * @param originalRequestMessage Original version of request corresponding to outgoing response message
     * @param latestRequestMessage   Latest version of request corresponding to outgoing response message
     * @param err                    Encountered error
     * @param disableTranslate       Disable translate for handler
     * @return Single error response message
     */
    private static Single<Message> createMpfErrorMessageForFailedResponse(
            MPFIntermediateMessageV2 messageV2, Message originalRequestMessage, Message latestRequestMessage,
            Throwable err, boolean disableTranslate) {
        if (!originalRequestMessage.getStack().isEmpty()) {
            String messageService = MessageUtils.getMessageServiceFromStack(originalRequestMessage);
            messageV2.getContextLogger().info("Message with messageProcessingId: "
                    + originalRequestMessage.getMessageProcessingId()
                    + " encountered errors with downstream requests/responses. Notifying parent "
                    + "messageService: " + messageService + ". Errors encountered were:", err);
            return createMpfErrorMessage(messageV2.getContextLogger(), messageService,
                    messageV2.getMessage(), originalRequestMessage, latestRequestMessage,
                    getTranslateClient(messageV2, disableTranslate),
                    originalRequestMessage.getCurrentRetryCount() + 1, err);
        } else {
            messageV2.getContextLogger()
                    .info("Message with messageProcessingId: {} has no stack. No parent to notify",
                            originalRequestMessage.getMessageProcessingId());
            return Single.error(err);
        }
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
            translateClient = Optional.of(getTranslateClient(messageV2.getContext()));
        }
        return translateClient;
    }

    /**
     * Get the translate client from the context
     *
     * @param context TLContext
     * @return translate client
     */
    public static TranslateClient getTranslateClient(TLContext context) {
        return context instanceof DnpContextRx
                    ? ((DnpContextRx) context).translate()
                    : ((DnpContextJs) context).translate();
    }

    /**
     * Get Rx Event Client from the context.
     *
     * @param context TLContext
     * @return Event Client Rx
     */
    private static EventClientRx getEventClient(TLContext context) {
        return context instanceof DnpContextRx
                ? ((DnpContextRx) context).transport().events()
                : ((DnpContextJs) context).contextRx().transport().events();
    }

    /**
     * Creates the error message to be published back to the calling message service.
     *
     * @param logger                 ContextLogger
     * @param messageService         Message Service
     * @param messageInError         Message that errored
     * @param originalRequestMessage Original version of the request message corresponding to the response message.
     * @param latestRequestMessage   Latest version of the request message corresponding to the response message.
     * @param translateClient        Translate Client
     * @param currentRetryCount      Current retry iteration to publish error message for
     * @param error                  Throwable error encountered
     * @return Single Message
     */
    public static Single<Message> createMpfErrorMessage(ContextLogger logger, String messageService,
                                                        Message messageInError, Message originalRequestMessage,
                                                        Message latestRequestMessage,
                                                        Optional<TranslateClient> translateClient,
                                                        int currentRetryCount, Throwable error) {
        return createMpfErrorResponseMessage(logger, messageService, messageInError.getPayload(), messageInError,
                originalRequestMessage, latestRequestMessage, translateClient, currentRetryCount, error);
    }

    /**
     * Creates the error message to be published back to the configured dead letter queue (DLQ).
     * As messages being sent to the DLQ will not be uploaded to S3, the initiatingPayload field of the error payload
     * will be removed to reduce the size of the kafka message.
     *
     * @param logger         ContextLogger
     * @param messageInError Message that errored
     * @param error          Throwable error encountered
     * @param mpfS3Client    MPF S3 client
     * @return Single Message
     */
    public static Single<Message> createMpfErrorMessageForDLQ(ContextLogger logger,
                                                              Message messageInError,
                                                              Throwable error,
                                                              MPFS3Client mpfS3Client) {
        return unwrapMessageIfOutbound(messageInError, mpfS3Client, logger)
                .flatMap(unwrappedMessage -> {
                    Single<Message> errorMessage;
                    if (unwrappedMessage.getMessageClass() == MPFMessageClass.FACT) {
                        errorMessage = createMpfErrorFactMessage(logger, unwrappedMessage, Optional.empty(), error);
                    } else {
                        // DLQ message will only be saved to kafka and will null out the initiating payload and s3
                        // details to meet kafka record size limit
                        errorMessage = createMpfErrorResponseMessage(logger, unwrappedMessage.getMessageService(), null,
                                unwrappedMessage, unwrappedMessage, unwrappedMessage, Optional.empty(), 0, error)
                                .map(message -> updateRegionsForDLQErrorResponse(unwrappedMessage, message));
                    }
                    return errorMessage;
                });
    }

    /**
     * Update the region fields for the DLQ error response message to the failed message's intended regions
     *
     * @param failedMessage Message that failed
     * @param errorResponse Error response message to update and publish to DLQ
     * @return Error response message updated to correspond with the regions of the failed message.
     */
    private static Message updateRegionsForDLQErrorResponse(Message failedMessage, Message errorResponse) {
        if (failedMessage.getMessageClass().isRequest) {
            errorResponse.withDestinationTLRegion(failedMessage.getOriginatingTLRegion())
                    .withOriginatingTLRegion(failedMessage.getDestinationTLRegion());
        } else {
            errorResponse.withDestinationTLRegion(failedMessage.getDestinationTLRegion())
                    .withOriginatingTLRegion(failedMessage.getOriginatingTLRegion());
        }
        return errorResponse;
    }

    /**
     * Creates the error message to be published to the given message service.
     *
     * @param logger                 ContextLogger
     * @param messageService         Message Service to send error message to.
     * @param initiatingPayload      Value to populate the initiatingPayload field of the error payload.
     * @param messageInError         Message that errored
     * @param originalRequestMessage Original version of request message corresponding to the response message
     * @param latestRequestMessage   Latest version of request message corresponding to the response message
     * @param translateClient        Translate Client
     * @param currentRetryCount      Current retry iteration to publish error message for
     * @param error                  Throwable error encountered
     * @return Single Message
     */
    private static Single<Message> createMpfErrorResponseMessage(ContextLogger logger, String messageService,
                                                                 String initiatingPayload, Message messageInError,
                                                                 Message originalRequestMessage,
                                                                 Message latestRequestMessage,
                                                                 Optional<TranslateClient> translateClient,
                                                                 int currentRetryCount, Throwable error) {
        boolean isMessageInErrorResponse = messageInError.getMessageClass().isResponse
                || messageInError.getMessageClass() == MPFMessageClass.ERROR_RESPONSE;
        MessageError messageError = getMessageError(error, isMessageInErrorResponse);
        EnvironmentManagerMpfErrorPayloadV1 errorPayload =
                getMPFErrorPayload(messageInError, messageError, currentRetryCount);
        errorPayload.getData().setInitiatingPayload(initiatingPayload);
        return MultiRegionMessageUtils.getCurrentTLRegion(logger)
                .flatMap(currentTLRegion -> MessageUtils.getMessageType(getMPFDeciderErrorMessageTypeFQN())
                        .map(redisMessageType -> {
                            Message message = MessageUtils.createResponseMessage(logger,
                                            MPF_DECIDER_ERROR_MESSAGE_TYPE, messageService,
                                            errorPayload, messageInError.getContext().getHeaders(),
                                            redisMessageType, originalRequestMessage.getMessageProcessingId(),
                                            originalRequestMessage.getMessageProcessingStartedTime(),
                                            originalRequestMessage.determineS3MessageKey(),
                                            getOriginatingTLRegionFromStack(originalRequestMessage.getStack())
                                                    .orElse(currentTLRegion.orElse(null)),
                                            currentTLRegion.orElse(originalRequestMessage.getDestinationTLRegion()),
                                            translateClient,
                                            originalRequestMessage.getStack(),
                                            originalRequestMessage.createMessageRequestDetailForSelf(),
                                            originalRequestMessage.getMessageFlow())
                                    .withRetrialConfiguration(originalRequestMessage.getRetrialConfiguration())
                                    .withCurrentRetryCount(currentRetryCount)
                                    .withMessageError(messageError);
                            return message.withS3Details(latestRequestMessage.getS3Details()
                                            .withRequestDetails(message.getS3Details().getRequestDetails()))
                                    .withStepName(originalRequestMessage.getStepName());
                        }));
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
        MessageError messageError = getMessageError(error, false);
        EnvironmentManagerMpfErrorPayloadV1 errorPayload =
                getMPFErrorPayload(messageInError, messageError, 0);
        errorPayload.getData().setInitiatingPayload(null);
        return NotificationMessageUtils.createFactMessage(logger, MPF_FACT_ERROR_MESSAGE_TYPE, errorPayload,
                        messageInError.getContext().getHeaders(), translateClient)
                .map(message -> message.withMessageError(messageError)
                        .withStepName(messageInError.getStepName())
                        .withDestinationTLRegion(messageInError.getDestinationTLRegion())
                        .withOriginatingTLRegion(messageInError.getOriginatingTLRegion()));
    }

    /**
     * Get MessageError object from Throwable.
     *
     * @param err        Throwable to build from
     * @param isResponse True if the throwable was thrown when processing a response message.
     * @return MessageError obj
     */
    public static MessageError getMessageError(Throwable err, boolean isResponse) {
        MessageError messageError = new MessageError()
                .withErrorMessage(err.getMessage())
                .withIsRetryableError(!isResponse && !shouldFailImmediately(err))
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
