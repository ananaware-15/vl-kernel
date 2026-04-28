/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.authorization.exception.TokenValidationException;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.exceptions.MPFPoisonMessageException;
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.ErrorArguments;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.mpfdlqmanager.indexdlqmessagetypedefv1.DlqMessage;
import com.tracelink.dnp.pojos.mpfdlqmanager.indexdlqmessagetypedefv1.MpfDlqManagerIndexDlqMessageTypeDefV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.exceptions.MPFMaxWaitCyclesExceededException;
import com.tracelink.dnp.sdk.exceptions.MPFMessageTooLargeException;
import com.tracelink.dnp.sdk.exceptions.MPFPostProcessingException;
import com.tracelink.dnp.sdk.exceptions.MPFSubmitTimerException;
import com.tracelink.dnp.sdk.exceptions.MPFWaitCycleException;
import com.tracelink.dnp.sdk.handlers.messages.v2.error.TLDefaultMpfErrorHandler;
import com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeMainHandlerV1;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.impl.logging.LoggerFactory;
import io.vertx.core.tracelink.impl.launcher.commands.TLWatcher;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.reactivestreams.Publisher;
import software.amazon.awssdk.services.s3.model.S3Exception;

import javax.annotation.Nonnull;
import java.lang.reflect.Constructor;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.DEFAULT_MAX_BACKOFF_IN_SECONDS;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.DEFAULT_USE_LINEAR_BACKOFF;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.MAX_BACKOFF_IN_SECONDS;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.USE_LINEAR_BACKOFF;
import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.doesMessageFileExistInS3;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.getOriginatingTLRegionFromStack;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.isForwardingOutboundMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.unwrapMessageIfOutbound;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.WAS_TRANSACTION_IN_ERROR_STATE;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.apache.commons.lang3.StringUtils.split;

public class MPFErrorHandlingUtil {

    private static final Logger LOGGER = LoggerFactory.getLogger(TLWatcher.class);
    public static final String ERROR_MESSAGE_TYPE_LOGICAL_NAME = "ERROR-MESSAGE-TYPE";
    public static final String ERROR_MESSAGE_TYPE_VERSION = "v1";
    public static final String MPF_FACT_ERROR_MESSAGE_TYPE = "environment-manager:mpf-notification-error-message:v1";

    public static final String IS_RETRYABLE_BY_DEFAULT = "isRetryableByDefault";
    public static final String MPF_NON_RETRYABLE_EXCEPTIONS = "mpfNonRetryableExceptions";
    public static final String INDEX_DLQ_MESSAGE_TYPE_V_1 = "mpf-dlq-manager:index-dlq-message:v1";
    public static final String INDEX_DLQ_MESSAGE_SCHEMA_V_1 = "mpf-dlq-manager:indexDlqMessageTypeDef:v1";
    private static final String DLQ_FACT = "DLQ-FACT";
    private static final String UNKNOWN_MSG_SERVICE = "unknown";
    private static final String DEFAULT_NON_RETRYABLE_EXCEPTIONS = getDefaultNonRetryableExceptions();
    public static final String ENCOUNTERED_ERROR_DURING_ERROR_HANDLING = "Error encountered when handling previous "
            + "error: ";
    private static Set<Class<?>> NON_RETRYABLE_EXCEPTIONS;
    private static final Set<Class<?>> RETRYABLE_EXCEPTIONS = getRetryableExceptions();
    public static final String TRANSACTION_DETAILS = "transactionDetails";
    public static final String PROCESS_STATUS = "processStatus";
    public static final String ERROR_MESSAGE = "errorMessage";
    public static final int DEFAULT_ERROR_CODE = 500;
    static final int MAX_LEGACY_DLQ_ERROR_MESSAGE_LENGTH = 10000;
    public static boolean IS_RETRYABLE_BY_DEFAULT_VALUE_DEFAULT = true; 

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
     * Apply exponential backoff for encountered exceptions.
     *
     * @param moduleContext Module Context to retrieve app config
     * @return Publisher to control retry
     */
    public static Function<Flowable<Throwable>, Publisher<?>> mpfRetryFunctionV2(ModuleContext moduleContext) {
        return errors -> {
            ExponentialRetryRx backoff = ExponentialRetryRx.builder()
                    .withExponentialDelay(EnvironmentUtils.getMessageBackoffMs(), 1.5)
                    .withMaximumRetryCount(EnvironmentUtils.getMessageRetries())
                    .withFailOnExceptionCheck(Throwable.class, throwable -> MPFErrorHandlingUtil.shouldFailImmediately(
                            throwable, moduleContext))
                    .build();
            return backoff.apply(errors);
        };
    }

    /**
     * Determine if the encountered exception should fail immediately or be retried.
     *
     * @param throwable     Encountered Exception
     * @param moduleContext Module context to retrieve app config
     * @return True if the message should NOT be retried, else false
     */
    public static boolean shouldFailImmediately(Throwable throwable, ModuleContext moduleContext) {
        if (checkForInvalidTokenException(throwable)) {
            return true;
        }
        boolean isRetryableByDefault = MapUtils.getBoolean(moduleContext.getConfigMap(),
                IS_RETRYABLE_BY_DEFAULT, IS_RETRYABLE_BY_DEFAULT_VALUE_DEFAULT);
        if (isRetryableByDefault) {
            // new logic: fail if it is in the list
            NON_RETRYABLE_EXCEPTIONS = getNonRetryableExceptions(moduleContext);
            return (throwable instanceof NonRetryableException || isExceptionInList(throwable, true));
        } else {
            // old logic: fail if it is not in the list
            return !(throwable instanceof RetryableException || throwable instanceof MPFRetryableException
                    || isExceptionInList(throwable, false));
        }
    }

    /**
     * Check if the caused exception is TokenValidationException
     *
     * @param throwable Throwable exception to check
     * @return true if caused exception is TokenValidationException
     */
    private static boolean checkForInvalidTokenException(Throwable throwable) {
        if (throwable instanceof DnpContextInitializationException) {
            return throwable.getCause() instanceof TokenValidationException;
        }
        return false;
    }

    /**
     * Compare exception against configured list of exceptions that should be retried or not.
     *
     * @param throwable             Encountered Exception
     * @param checkNonRetryableList  boolean to determine what list to compare against
     * @return true if exception is in the exception list based on checkRetryableList, else false
     */
    private static boolean isExceptionInList(Throwable throwable, boolean checkNonRetryableList) {
        var exceptionFound = false;
        Class<?> clazz = throwable.getClass();
        while (clazz != null) {
            if (checkNonRetryableList) {
                if (NON_RETRYABLE_EXCEPTIONS.contains(clazz)) {
                    exceptionFound = true;
                    break;
                }
            } else {
                if (RETRYABLE_EXCEPTIONS.contains(clazz)) {
                    exceptionFound = true;
                    break;
                }
            }
            clazz = clazz.getSuperclass();
        }
        return exceptionFound;
    }

    /**
     * Returns true if the throwable is a throttling S3Exception
     *
     * @param exception Exception to check if it is for s3 throttling.
     * @return True if exception is a S3 throttling exception. False, otherwise.
     */
    public static boolean isS3ThrottlingException(Throwable exception) {
        return exception instanceof S3Exception && ((S3Exception) exception).isThrottlingException();
    }

    /**
     * Returns true if the throwable is an MPFSubmitTimerException
     *
     * @param exception Exception to check if it is a timer submission exception.
     * @return True if exception is an MPFSubmitTimerException. False, otherwise.
     */
    public static boolean isMPFSubmitTimerException(Throwable exception) {
        return exception instanceof MPFSubmitTimerException;
    }

    /**
     * Returns true if the throwable is an MPFPostProcessingException
     *
     * @param exception Exception to check if it is a post-processing exception.
     * @return True if the exception is an MPFPostProcessingException. False, otherwise.
     */
    public static boolean isMpfPostProcessingException(Throwable exception) {
        return exception instanceof MPFPostProcessingException;
    }

    /**
     * Returns true if the throwable is an MPFPoisonMessageException
     *
     * @param exception Exception to check if it is a poison message exception.
     * @return True if exception is an MPFPoisonMessageException. False, otherwise.
     */
    public static boolean isMPFPoisonMessageException(Throwable exception) {
        return exception instanceof MPFPoisonMessageException;
    }

    /**
     * Returns true if the throwable is an exception thrown by MPF indicating the message was memory throttled.
     *
     * @param exception Exception to check if it is for memory throttling
     * @return True if the exception is a memory throttling exception thrown by MPF. False, otherwise.
     */
    public static boolean isMemoryThrottlingException(Throwable exception) {
        return exception instanceof MPFMessageTooLargeException
                || exception instanceof MPFMaxWaitCyclesExceededException || exception instanceof MPFWaitCycleException;
    }

    public static boolean isErrorMessageType(String messageType, String appName) {
        return messageType != null && messageType.equals(getErrorMessageTypeFQN(appName));
    }

    /**
     * Get the set of exception Classes that will be used to determine if an exception should be retried or not.
     *
     * @return Set of Exception Classes that should be retried when encountered.
     */
    private static Set<Class<?>> getRetryableExceptions() {
        return EnvironmentUtils.getMpfRetryableExceptions().stream()
                .map(MPFErrorHandlingUtil::getClassFromString)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toSet());
    }

    /**
     * Get the set of exception Classes that will be used to determine if an exception should be retried or not.
     *
     * @return Set of Exception Classes that should be retried when encountered.
     */
    private static String getDefaultNonRetryableExceptions() {
        return EnvironmentUtils.getMpfNonRetryableExceptions();
    }

    /**
     * Get the set of exception Classes that will be used to determine if an exception should be retried or not.
     *
     * @return Set of Exception Classes that should be retried when encountered.
     */
    private static Set<Class<?>> getNonRetryableExceptions(ModuleContext moduleContext) {
        return Arrays.stream(split(MapUtils.getString(moduleContext.getConfigMap(),
                        MPF_NON_RETRYABLE_EXCEPTIONS, DEFAULT_NON_RETRYABLE_EXCEPTIONS), ","))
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
    private static Optional<Class<?>> getClassFromString(String className) {
        Optional<Class<?>> clazz = Optional.empty();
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
     * @param originalCallStack          Original Call stack of the message
     * @param moduleContext              Module context for handler
     * @param disableTranslate           Disable translate for handler
     * @param err                        encountered Throwable
     * @param mpfS3Helper                MPF s3 helper
     * @return Error message to be published or Single error of the passed in Throwable.
     */
    public static Single<List<MPFPayloadBase>> handleMessageError(MPFIntermediateMessageV2 messageV2,
                                                                  List<MessageStackEntry> messageInErrorMessageStack,
                                                                  Map<String, Object> originalCallStack,
                                                                  ModuleContext moduleContext,
                                                                  boolean disableTranslate, Throwable err,
                                                                  MPFS3Helper mpfS3Helper) {
        return handleMessageError(messageV2, messageInErrorMessageStack, originalCallStack, moduleContext,
                disableTranslate, err, mpfS3Helper, true);
    }

    /**
     * Handle error caused when processing a message. Creates an error message to be published
     * back to the calling message service, if one exists, submitting a timer for retry, or propagating the error.
     *
     * @param messageV2                  Message that caused the error
     * @param messageInErrorMessageStack Message stack of the message that failed
     * @param originalCallStack          Original Call stack of the message
     * @param moduleContext              Module context for handler
     * @param disableTranslate           Disable translate for handler
     * @param err                        encountered Throwable
     * @param mpfS3Helper                MPF s3 helper
     * @param wasHandlerInvoked          Indicate if the handler was invoked
     * @return Error message to be published or Single error of the passed in Throwable.
     */
    public static Single<List<MPFPayloadBase>> handleMessageError(MPFIntermediateMessageV2 messageV2,
                                                                  List<MessageStackEntry> messageInErrorMessageStack,
                                                                  Map<String, Object> originalCallStack,
                                                                  ModuleContext moduleContext,
                                                                  boolean disableTranslate, Throwable err,
                                                                  MPFS3Helper mpfS3Helper, boolean wasHandlerInvoked) {
        if (isMPFPoisonMessageException(err)) {
            return Single.error(err);
        }
        messageV2.getMessage().setMessageState(MPFMessageState.ERROR);
        messageV2.setErrorMessageState();
        if (isS3ThrottlingException(err)) {
            return Single.error(err);
        }
        if (StringUtils.isEmpty(messageV2.getMessage().getPayload())) {
            messageV2.getContextLogger().info(
                    "Message was not retrieved from S3 before encountering error "
                    + "so will be unable to retry or notify caller. Will send message to DLQ.");
            return Single.error(err);
        }
        if (messageV2.getMessage().getMessageType().startsWith(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE)
                && !shouldFailImmediately(err, moduleContext)
        ) {
            return Single.error(new MPFSubmitTimerException(err.getMessage()).initCause(err));
        }
        return Single.fromCallable(() -> {
            messageV2.getContextLogger().info("Handling error from message with key: {}",
                    messageV2.getMessage().getS3MessageKey(), err);
            return messageV2.getMessage().withStack(messageInErrorMessageStack);
        }).flatMap(messageInError -> unwrapMessageIfOutbound(messageInError, mpfS3Helper, messageV2.getContextLogger()))
        .flatMap(messageInError -> updateWorkflowStatusIfNeeded(messageInError, mpfS3Helper,
                moduleContext, err, messageV2.getContextLogger(), messageV2.getContext())
                .toSingleDefault(messageInError))
        .flatMap(messageInError ->
                getErrorResponseMessage(messageV2, moduleContext, disableTranslate, err, mpfS3Helper, messageInError,
                        originalCallStack, wasHandlerInvoked))
        .flatMap(errorResponseMessage ->
                handlePayloadUpdateIfNeeded(messageV2, mpfS3Helper, errorResponseMessage))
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
                messageV2.getContextLogger().debug("Message is multi-region, updating the history "
                        + "with outbound message");
                return createOutboundMessageForError(messageV2, errorResponseMessage, moduleContext,
                        disableTranslate, mpfS3Helper);
            } else {
                messageV2.getContextLogger().debug("Message is not multi-region, no updates "
                        + "to pre-signed urls and payload needed.");
                return Single.just(errorResponseMessage);
            }
        })
        .map(errorResponseMessage -> setOriginatingRegionForOutboundErrorResponse(errorResponseMessage,
                messageV2.getMessage()))
        .map(List::of);
    }

    /**
     * Get the error response message to be published.
     *
     * @param messageV2         Intermediate message that caused the error
     * @param moduleContext     Module context for handler
     * @param disableTranslate  Disable translate for handler
     * @param err               encountered Throwable
     * @param mpfS3Helper       MPF s3 helper
     * @param messageInError    Message that caused the error
     * @param originalCallStack Original call stack
     * @param wasHandlerInvoked Indicate whether the handler was invoked
     * @return  Single of error message response
     */
    private static Single<Message> getErrorResponseMessage(MPFIntermediateMessageV2 messageV2,
                                                           ModuleContext moduleContext,
                                                           boolean disableTranslate,
                                                           Throwable err,
                                                           MPFS3Helper mpfS3Helper,
                                                           Message messageInError,
                                                           Map<String, Object> originalCallStack,
                                                           boolean wasHandlerInvoked) {
        if (messageInError.getMessageClass().isRequest && CollectionUtils.isNotEmpty(messageInError.getStack())) {
            return handleRequestError(messageV2, messageInError, err, disableTranslate, mpfS3Helper, moduleContext,
                    wasHandlerInvoked);
        } else if (!shouldFailImmediately(err, moduleContext)
                && CollectionUtils.isEmpty(messageInError.getStack())) {
            return handleRetryForError(messageV2, messageInError, err, disableTranslate,
                    mpfS3Helper, moduleContext, originalCallStack);
        } else if (RequestMessageUtils.isResponseOrErrorMessageClass(messageInError.getMessageClass())) {
            return handleResponseError(messageV2, messageInError, err, disableTranslate, mpfS3Helper,
                    moduleContext, originalCallStack, wasHandlerInvoked);
        } else {
            return Single.error(err);
        }
    }

    /**
     * Check if the message in error has an associated transaction workflow object. If it does, update the processStatus
     * to the appropriate error case.
     *
     * @param messageInError    Message that encountered an error
     * @param mpfS3Helper       MPF S3 Helper
     * @param moduleContext     Module Context
     * @param error             Encountered Error
     * @param logger            Context Logger
     * @return Completable
     */
    private static Completable updateWorkflowStatusIfNeeded(Message messageInError, MPFS3Helper mpfS3Helper,
                                                                ModuleContext moduleContext, Throwable error,
                                                                ContextLogger logger, TLContext context) {
        return Single.fromCallable(() -> StringUtils.isNotBlank(messageInError.getTransactionObjectId()))
                .flatMapCompletable(isTransactionWorkflow -> {
                    logger.info("updateWorkflowStatusIfNeeded isTransactionWorkflow value is "
                            + isTransactionWorkflow);
                    if (isTransactionWorkflow) {
                        return getAndUpdateWorkflowStatus(
                                messageInError, mpfS3Helper, moduleContext, error, logger, context);
                    } else {
                        return Completable.complete();
                    }
                });
    }

    /**
     * Get the associated transaction workflow object and update its processStatus.
     *
     * @param messageInError    Message that encountered an error
     * @param mpfS3Helper       MPF S3 Helper
     * @param moduleContext     Module Context
     * @param error             Encountered Error
     * @param logger            Context Logger
     * @return Completable
     */
    private static Completable getAndUpdateWorkflowStatus(Message messageInError, MPFS3Helper mpfS3Helper,
                                                              ModuleContext moduleContext, Throwable error,
                                                              ContextLogger logger, TLContext context) {
        return mpfS3Helper.getTransactionWorkflowObject(messageInError, moduleContext.getApplicationName())
                .flatMapCompletable(workflowObject -> updateWorkflowStatus(messageInError, moduleContext,
                        error, workflowObject, logger, context)
                ).onErrorResumeNext(err -> {
                    logger.error("Error updating transactionWorkflow object with "
                            + "transactionWorkflowId: " + messageInError.getTransactionObjectId(), err);
                    return Completable.error(new MPFPostProcessingException(err.getMessage(), err));
                });
    }

    /**
     * Update the associated transaction workflow object.
     *
     * @param messageInError Message that encountered an error
     * @param moduleContext  Module Context
     * @param error          Encountered Error
     * @param workflowObject Object to update
     * @param logger         Context Logger
     * @return Completable
     */
    private static Completable updateWorkflowStatus(Message messageInError, ModuleContext moduleContext,
                                                    Throwable error, JsonObject workflowObject, ContextLogger logger,
                                                    TLContext context) {
        JsonObject transactionDetails = workflowObject.at(TRANSACTION_DETAILS, JsonObject.class);
        String schemaId = workflowObject.getString(JsonAttributes.SCHEMA_ID);
        String schemaVersion = "v" + workflowObject.getInteger(JsonAttributes.SCHEMA_VERSION) + ".json";
        String schemaToFetch = "types/" + String.join(":", schemaId, schemaVersion);
        logger.debug("Fetching schema for [{}] in {}", schemaToFetch, moduleContext.getApplicationName());
        Maybe<String> maybeSchema = StringUtils.isEmpty(schemaId) ? Maybe.empty()
                : SchemasRepo.getInstance(logger).getSchemaForEventAndApp(
                moduleContext.getApplicationName(), schemaToFetch);
        logger.info("inside updateWorkflowStatus");
        return maybeSchema.toSingle("")
                .flatMap(schemaWeWant -> {
                    logger.debug("Desired schema = [{}]", schemaWeWant);
                    return StringUtils.isEmpty(schemaWeWant) ? Single.just(new JsonObject())
                            : JsonObject.fromJson(schemaWeWant).toSingle();
                })
                .flatMapCompletable(schemaJson -> {
                    logger.info("before wasTransactionInErrorState fetch");
                    boolean wasTransactionInErrorState = transactionDetails.getString(PROCESS_STATUS)
                            .equals(TransactionProcessStatus.ERROR.value());
                    if (StringUtils.isEmpty(transactionDetails.getString(ERROR_MESSAGE))) {
                        logger.debug("Error message info for transaction will be populated");
                        transactionDetails.put(ERROR_MESSAGE, "[" + logger.getLicensePlate() + "] "
                                + error.getMessage());
                    }
                    TransactionProcessStatus status = getWorkflowStatus(messageInError, moduleContext, error);
                    logger.info("status from getWorkflowStatus is " + status);
                    if (status == TransactionProcessStatus.fromValue(transactionDetails.getString(PROCESS_STATUS))
                            && !wasTransactionInErrorState) {
                        logger.info("Error message info for transaction population skipped");
                        logger.debug("Error message info for transaction population skipped");
                        return Completable.complete();
                    }
                    logger.info("after if loop or skip loop ");

                    if (TransactionProcessStatus.ERROR == status
                            && transactionDetails.containsKey(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)
                            && !wasTransactionInErrorState) {
                        transactionDetails.put(
                                JsonAttributes.TRANSACTION_PAUSED_START_TIME, Instant.now().toEpochMilli());
                        workflowObject.put(
                                TRANSACTION_DETAILS, WorldviewWorkflowHelper.calculateTransactionProcessingTime(
                                        transactionDetails, workflowObject.getLong(JsonAttributes.LAST_UPDATE_DATE)));
                    }
                    if (TransactionProcessStatus.ERROR == status
                            && transactionDetails.containsKey(JsonAttributes.IS_RESPONSE_SENT)
                            && !wasTransactionInErrorState) {
                        workflowObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(
                                JsonAttributes.IS_RESPONSE_SENT, Boolean.TRUE);
                    }
                    transactionDetails.put(PROCESS_STATUS, status);
                    workflowObject.put(WAS_TRANSACTION_IN_ERROR_STATE , wasTransactionInErrorState);
                    messageInError.withPayload(workflowObject.toString());
                    logger.info("after updating mpf message with error payload. "
                            + messageInError.getPayload());

                    return Maybe.just(context)
                            .flatMap(tlContext -> {
                                if (tlContext instanceof DnpContextRx) {
                                    logger.debug("DnpContext is from Java Application");
                                    return Maybe.just((DnpContextRx) tlContext);
                                }
                                if (tlContext instanceof DnpContextJs) {
                                    logger.debug("DnpContext is from JS Application");
                                    return Maybe.just(((DnpContextJs) tlContext).contextRx());
                                }
                                return Maybe.empty();
                            })
                            .flatMapCompletable(contextRx ->
                                    contextRx.worldview().tls3().upsert(S3TypeEnum.STATIC, ESIndexTypeEnum.MUTABLE,
                                                    messageInError.getTransactionObjectId(), workflowObject,
                                                    S3Options.builder().withEnableOptimisticLocking(true).build()
                                            )
                                            .flatMapCompletable(ing ->
                                                    Maybe.just(status)
                                                            .filter(state ->
                                                                    TransactionProcessStatus.ERROR.equals(state)
                                                                            && !wasTransactionInErrorState)
                                                            .flatMapCompletable(ignored ->
                                                                    new TransactionWorkflowRuntimeMainHandlerV1()
                                                                            .withRedisClient(
                                                                                    ((DnpContextRxImpl) contextRx)
                                                                                            .getRedisClient()
                                                                            )
                                                                            .sendErrorFact(contextRx, workflowObject)
                                                                            .doFinally(() ->
                                                                                 TransactionWorkflowRuntimeMainHandlerV1
                                                                                         .publishTWRMetrics(
                                                                                                 contextRx,
                                                                                                 workflowObject)
                                                                            )
                                                                            .onErrorComplete()
                                                            )
                                            )
                            );
                });
    }

     /**
      * Get the correct workflow status based on error type and number of retries.
      *
      * @param messageInError    Message that resulted in error
      * @param moduleContext     Module Context
      * @param error             Encountered error
      * @return TransactionProcessStatus
      */
    private static TransactionProcessStatus getWorkflowStatus(Message messageInError, ModuleContext moduleContext,
                                                              Throwable error) {
        return !shouldFailImmediately(error, moduleContext)
                && messageInError.getCurrentRetryCount() < messageInError.getRetrialConfiguration().getMaxRetryCount()
                ? TransactionProcessStatus.RETRYING
                : TransactionProcessStatus.ERROR;
    }

    /**
     * Check if context is non-null. If it is, attempt to do URL replacement and update the payload, else just return
     * the error message.
     *
     * @param messageV2             Message that caused the error
     * @param mpfS3Helper           MPF S3 Helper
     * @param errorResponseMessage  Error response message
     * @return Single of errorResponseMessage
     */
    private static Single<Message> handlePayloadUpdateIfNeeded(MPFIntermediateMessageV2 messageV2,
                                                               MPFS3Helper mpfS3Helper,
                                                               Message errorResponseMessage) {
        return Single.fromCallable(() -> Objects.isNull(messageV2.getContext()))
                .flatMap(contextIsNull -> {
                    if (!contextIsNull) {
                        return MessageUtils.updateMessagePayloadForOutgoingMessage(errorResponseMessage,
                                messageV2.getContext(), mpfS3Helper);
                    } else {
                        messageV2.getContextLogger().warn("Context is null on message in error with key {} No "
                                + "pre-signed URLs will be replaced", messageV2.getMessage().getS3MessageKey());
                        return Single.just(errorResponseMessage);
                    }
                });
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
     * Creates an outbound message for error response and updates the history
     *
     * @param messageV2             intermediateMessage to use
     * @param errorResponseMessage  error message to update
     * @param moduleContext         module context to use
     * @param disableTranslate      true is translate is disabled
     * @param mpfS3Helper           s3 helper to use
     * @return Single of the outbound message.
     */
    private static Single<Message> createOutboundMessageForError(MPFIntermediateMessageV2 messageV2,
                                                                 Message errorResponseMessage,
                                                                 ModuleContext moduleContext,
                                                                 boolean disableTranslate,
                                                                 MPFS3Helper mpfS3Helper) {
        return MultiRegionMessageUtils.createOutboundMessage(
                        errorResponseMessage, moduleContext, messageV2.getContextLogger(),
                        MPFErrorHandlingUtil.getTranslateClient(messageV2, disableTranslate),
                        mpfS3Helper, ModuleCollection.getItem(moduleContext, MetricRegistry.class))
                .flatMap(outboundMessage -> RequestMessageUtils.saveMessageToHistory(
                        errorResponseMessage, outboundMessage, mpfS3Helper, messageV2.getContextLogger())
                        .toSingleDefault(outboundMessage));
    }

    /**
     * Handle error caused when a decider or activity is processing a request message. Creates an error message to be
     * published back to the calling message service, if one exists, else propagates the error.
     *
     * @param messageV2         Intermediate message that caused the error
     * @param messageInError    Message to create error response for
     * @param err               encountered Throwable
     * @param disableTranslate  disable translate for the handler
     * @param mpfS3Helper       helper for s3 ops
     * @param wasHandlerInvoked Indicate whether the handler was invoked
     * @return Single error message to be published or Single error of the passed in Throwable.
     */
    private static Single<Message> handleRequestError(MPFIntermediateMessageV2 messageV2,
                                                      Message messageInError,
                                                      Throwable err, boolean disableTranslate,
                                                      MPFS3Helper mpfS3Helper, ModuleContext moduleContext,
                                                      boolean wasHandlerInvoked) {
        return Single.fromCallable(() -> messageInError.getCurrentRetryCount() + 1)
                .flatMap(currentRetryCount -> {
                    String messageService = MessageUtils.getMessageServiceFromStack(messageInError);
                    messageV2.getContextLogger().error("In pod error retries exceeded for request message with "
                                    + "s3MessageKey: {} exception class: {}, and exception message: {}. Error "
                                    + "Message will be sent to message service: {} for retry number: {}",
                            messageInError.getS3MessageKey(),
                            err.getClass(),
                            err.getMessage(),
                            messageService,
                            currentRetryCount,
                            err);
                    Single<Message> latestMessageSingle;
                    if (isMemoryThrottlingException(err)) {
                        latestMessageSingle = Single.just(messageInError);
                    } else {
                        latestMessageSingle = mpfS3Helper.getAndDecodeS3File(
                                MessageKeyUtils.determineS3MessageKey(messageInError), messageV2.getContextLogger())
                                .onErrorReturn(readErr -> {
                                    messageV2.getContextLogger().warn("Failed to read latest s3Details for message"
                                            + " with key " + MessageKeyUtils.determineS3MessageKey(messageInError)
                                            + ", using s3Details from the version that failed.", readErr);
                                    return messageInError;
                                });
                    }
                    return latestMessageSingle.flatMap(latestMessage ->
                            MPFErrorHandlingUtil.createMpfErrorMessage(messageV2.getContextLogger(),
                                    messageService, messageInError,
                                    messageInError, latestMessage, messageV2.getUpdatedHeader(),
                                    MPFErrorHandlingUtil.getTranslateClient(messageV2, disableTranslate),
                                    currentRetryCount, err, moduleContext, wasHandlerInvoked));
                });
    }

    /**
     * Handle Error from Error handler. If there is a parent of the decider service for this handler,
     * sent an error response message upstream to indicate the nested workflow ended in error.
     *
     * @param messageV2         Intermediate message processed that failed
     * @param message           Message that failed or message wrapped by outbound message which failed.
     * @param err               Encountered error
     * @param disableTranslate  Disable translate for handler
     * @param mpfS3Helper       MPF s3 helper
     * @param originalCallStack Original call stack
     * @param wasHandlerInvoked Indicate whether the handler was invoked
     * @return Single error response message
     */
    private static Single<Message>  handleResponseError(MPFIntermediateMessageV2 messageV2, Message message,
                                                        Throwable err, boolean disableTranslate,
                                                        MPFS3Helper mpfS3Helper, ModuleContext moduleContext,
                                                        Map<String, Object> originalCallStack,
                                                        boolean wasHandlerInvoked) {
        return Single.fromCallable(() -> {
            messageV2.getContextLogger()
                    .debug(() -> "Found messageInError with s3MessageKey "
                            + messageV2.getMessage().getS3MessageKey());
            return CollectionUtils.isEmpty(messageV2.getMessage().getStack());
        }).flatMap(stackIsEmpty -> {
            if (stackIsEmpty) {
                messageV2.getContextLogger()
                        .warn("Message with key {} does not have a "
                                        + "stack. Something must have gone wrong",
                                messageV2.getMessage().getS3MessageKey());
                return Single.error(err);
            } else if (isForwardingOutboundMessage(messageV2.getMessage())) {
                return handleRetryForError(messageV2, message, err, disableTranslate,
                        mpfS3Helper, moduleContext, originalCallStack);
            } else {
                return getAndUpdateParentMessage(messageV2, err, disableTranslate, mpfS3Helper, moduleContext,
                        originalCallStack, wasHandlerInvoked);
            }
        });
    }

    /**
     * Handle error for an outbound message wrapping a response message by submitting timer for retry.
     *
     * @param messageV2         Intermediate message processed that failed
     * @param message           Message that failed or message wrapped by outbound message which failed.
     * @param err               Encountered error
     * @param disableTranslate  Disable translate for handler
     * @param mpfS3Helper       MPF s3 helper
     * @param moduleContext     Module Context
     * @param originalCallStack Original call stack
     * @return Single timer message for retry or single error if retries exhausted.
     */
    private static Single<Message> handleRetryForError(MPFIntermediateMessageV2 messageV2, Message message,
                                                       Throwable err, boolean disableTranslate,
                                                       MPFS3Helper mpfS3Helper, ModuleContext moduleContext,
                                                       Map<String, Object> originalCallStack) {
        String currentAppName = moduleContext.getApplicationName();
        return Single.fromCallable(() -> messageV2.getMessage().getCurrentRetryCount() + 1)
                .flatMap(currentRetryCount -> {
                    messageV2.getMessage().setRetrialConfiguration(MessageUtils
                            .createRetrialConfigurationIfNeeded(messageV2.getMessage().getRetrialConfiguration()));
                    int maxRetryCount = messageV2.getMessage().getRetrialConfiguration().getMaxRetryCount();

                    if (currentRetryCount > maxRetryCount) {
                        messageV2.getContextLogger().error(message.getS3MessageKey()
                                + " has encountered an error and has exceeded the maxRetryCount " + maxRetryCount, err);
                        return Single.error(err);
                    } else {
                        if (Objects.nonNull(messageV2.getUpdatedHeader())) {
                            // If processor not invoked, updatedHeader may be null, but there is also no new entry for
                            // the failed handler, so no need to set stack to original
                            messageV2.getUpdatedHeader().setStack(originalCallStack);
                        }
                        messageV2.getMessage().setCurrentRetryCount(currentRetryCount);
                        SingleMessage<TLObject> singleMessage = new SingleMessageImpl<>(messageV2,
                                messageV2.getDecodedPayload());
                        TLDefaultMpfErrorHandler errorHandler = new TLDefaultMpfErrorHandler();
                        long waitIntervalSecs = calculateWaitIntervalSecs(
                                messageV2.getContext(), errorHandler,
                                currentRetryCount,
                                messageV2.getMessage().getRetrialConfiguration().getParkBackOffInSeconds(),
                                singleMessage);

                        return uploadMessageToS3(messageV2, mpfS3Helper)
                                .doOnComplete(() -> messageV2.getContextLogger().error(
                                        "Encountered error while processing"
                                        + " message with key: " + message.getS3MessageKey()
                                        + ". Will submit an MPF timer to replay the message for retry number "
                                        + currentRetryCount + " with wait interval "
                                        + waitIntervalSecs + " seconds."))
                                .andThen(Single.defer(() -> isForwardingOutboundMessage(messageV2.getMessage())
                                        ? updateMessagePayloadForOutboundRequestRetry(messageV2, message, mpfS3Helper)
                                        .flatMap(updatedMessage ->
                                                createTimerMessageForOutboundRequestReplay(messageV2,
                                                        waitIntervalSecs, disableTranslate, currentAppName))
                                        : createTimerMessageForOutboundRequestReplay(
                                        messageV2, waitIntervalSecs, disableTranslate, currentAppName)))
                                .onErrorResumeNext(newError -> getErrorHandlingException(err, newError, moduleContext));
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
            MPFS3Helper mpfS3Helper) {
        return MessageUtils.getPayloadToUpdateForOutgoingMessage(multiRegionResponseMessage)
                .flatMap(payloadToUpdateAndSchemaName -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(new EventClientHolder(outboundIntermediateMessage.getContext()),
                                payloadToUpdateAndSchemaName.getRight())
                        .flatMapCompletable(urlFields -> mpfS3Helper.copyPresignedUrlsToMPFS3Location(urlFields,
                                payloadToUpdateAndSchemaName.getLeft(), payloadToUpdateAndSchemaName.getRight(),
                                multiRegionResponseMessage,
                                outboundIntermediateMessage.getContextLogger()))
                        .andThen(Single.defer(() -> Json.encode(payloadToUpdateAndSchemaName.getLeft()).toSingle()))
                        .flatMap(updatedInnerPayload -> MessageUtils.getUpdatedPayloadForForwardingMessage(
                                outboundIntermediateMessage.getMessage().getPayload(),
                                outboundIntermediateMessage.getMessage().getPayloadSchemaName(), updatedInnerPayload,
                                outboundIntermediateMessage.getContextLogger(), mpfS3Helper)))
                .map(updatedForwardingPayload ->
                        outboundIntermediateMessage.getMessage().withPayload(updatedForwardingPayload))
                .doOnError(err -> outboundIntermediateMessage.getContextLogger().error("Failed to copy presigned "
                        + "urls for outgoing message with key "
                        + outboundIntermediateMessage.getMessage().getS3MessageKey(), err));
    }

    /**
     * Create timer message to retry sending an outbound request for a multi-region response message.
     *
     * @param messageV2        Failed incoming message
     * @param waitIntervalSecs Time interval for retry timer to wait before executing
     * @param disableTranslate Disable translate for handler
     * @param currentAppName   Name of current app
     * @return Submit timer message to create MPF timer to replay outbound request message.
     */
    private static Single<Message> createTimerMessageForOutboundRequestReplay(MPFIntermediateMessageV2 messageV2,
                                                                              long waitIntervalSecs,
                                                                              boolean disableTranslate,
                                                                              String currentAppName) {
        return MessageTimerUtils.createTimerMessageForReplay(messageV2, waitIntervalSecs, disableTranslate,
                getTranslateClient(messageV2.getContext()), currentAppName);
    }

    /**
     * Get the parent message from s3 and update its history and childList.
     *
     * @param messageV2         Intermediate message
     * @param err               Encountered error
     * @param disableTranslate  Disable translate for handler
     * @param mpfS3Helper       MPF s3 helper
     * @param moduleContext     Module context
     * @param originalCallStack Original call stack
     * @param wasHandlerInvoked Indicate whether the handler was invoked
     * @return Single error response message
     */
    private static Single<Message> getAndUpdateParentMessage(MPFIntermediateMessageV2 messageV2,
                                                             Throwable err, boolean disableTranslate,
                                                             MPFS3Helper mpfS3Helper,
                                                             ModuleContext moduleContext,
                                                             Map<String, Object> originalCallStack,
                                                             boolean wasHandlerInvoked) {
        return Single.fromCallable(() -> MessageUtils.getLatestMessageStackEntry(messageV2.getMessage()))
                .flatMap(parentMessageEntry -> mpfS3Helper.getAndDecodeS3File(parentMessageEntry, true,
                                messageV2.getContextLogger())
                        .flatMap(latestParentMessage -> (StringUtils.isBlank(parentMessageEntry.getS3VersionId())
                                || latestParentMessage.getS3VersionId().equals(parentMessageEntry.getS3VersionId())
                                ? Single.just(latestParentMessage)
                                : mpfS3Helper.getAndDecodeS3File(parentMessageEntry, false,
                                messageV2.getContextLogger()))
                                .flatMap(originalParentMessage -> {
                                    messageV2.setOriginalContextualOwner(
                                            originalParentMessage.getContext().getHeaders().getContextualOwner());
                                    messageV2.setOriginalAuthzToken(
                                            originalParentMessage.getContext()
                                                    .getHeaders().getContext().getAuthzToken());
                                    return createMpfErrorMessageForFailedResponse(messageV2, originalParentMessage,
                                            latestParentMessage, err, disableTranslate, mpfS3Helper, moduleContext,
                                            originalCallStack, wasHandlerInvoked);
                                }))
                        .onErrorResumeNext(s3Err -> {
                            if (!s3Err.equals(err)) {
                                messageV2.getContextLogger()
                                        .error("Error encountered getting and updating the message that triggered the "
                                                + "initial error with s3MessageKey: "
                                                + parentMessageEntry.getS3MessageKey(), s3Err);
                                return getErrorHandlingException(err, s3Err, moduleContext);
                            }
                            return Single.error(err);
                        }));
    }

    /**
     * Handle exceptions thrown during error handling. If the error is retry-able, throw a MPFErrorProcessingException
     * wrapping the new error. If the error is not retry-able, throw the original error.
     *
     * @param originalError Originally encountered error which initiated the error handling process.
     * @param newError      Error encountered during error handling.
     * @param moduleContext Module context.
     * @return  Single.error
     */
    public static Single<Message> getErrorHandlingException(Throwable originalError, Throwable newError,
                                                      ModuleContext moduleContext) {
        return Single.error(shouldFailImmediately(newError, moduleContext)
                ? originalError
                : new MPFPostProcessingException(ENCOUNTERED_ERROR_DURING_ERROR_HANDLING + originalError.getMessage(),
                newError));
    }

    /**
     * Create the Mpf error response message for a failed response message.
     *
     * @param messageV2              Intermediate message
     * @param originalRequestMessage Original version of request corresponding to outgoing response message
     * @param latestRequestMessage   Latest version of request corresponding to outgoing response message
     * @param err                    Encountered error
     * @param disableTranslate       Disable translate for handler
     * @param mpfS3Helper            s3 helper
     * @param moduleContext          module context
     * @param originalCallStack      Original call stack
     * @param wasHandlerInvoked      Indicate whether the handler was invoked
     * @return Single error response message
     */
    private static Single<Message> createMpfErrorMessageForFailedResponse(
            MPFIntermediateMessageV2 messageV2, Message originalRequestMessage, Message latestRequestMessage,
            Throwable err, boolean disableTranslate, MPFS3Helper mpfS3Helper, ModuleContext moduleContext,
            Map<String, Object> originalCallStack, boolean wasHandlerInvoked) {
        if (!originalRequestMessage.getStack().isEmpty()) {
            String messageService = MessageUtils.getMessageServiceFromStack(originalRequestMessage);
            messageV2.getContextLogger().info("Message with s3MessageKey: "
                    + originalRequestMessage.getS3MessageKey()
                    + " encountered errors with downstream requests/responses. Notifying parent "
                    + "messageService: " + messageService + ". Errors encountered were:", err);
            MessageUtils.updateContextualOwnerForResponseMessage(messageV2);
            MessageUtils.updateAuthzTokenForResponseMessage(messageV2);
            return createMpfErrorMessage(messageV2.getContextLogger(), messageService,
                    messageV2.getMessage(), originalRequestMessage, latestRequestMessage, messageV2.getUpdatedHeader(),
                    getTranslateClient(messageV2, disableTranslate),
                    originalRequestMessage.getCurrentRetryCount() + 1, err, moduleContext,
                    wasHandlerInvoked);
        } else {
            messageV2.getContextLogger()
                    .debug("Message with s3MessageKey: {} has no stack. No parent to notify. Will attempt retry",
                            originalRequestMessage.getS3MessageFile());
            return  !shouldFailImmediately(err, moduleContext)
                    ? handleRetryForError(messageV2, messageV2.getMessage(), err, disableTranslate,
                    mpfS3Helper, moduleContext, originalCallStack)
                    : Single.error(err);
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
    private static EnvironmentManagerMpfErrorPayloadV2 getMPFErrorPayload(Message message, MessageError messageError,
                                                                          int currentRetryCount) {
        return new EnvironmentManagerMpfErrorPayloadV2()
                .withData(new Data().withInitiatingMessageType(message.getMessageType())
                        .withInitiatingMessageService(message.getMessageService())
                        .withInitiatingPayload(message.getPayload())
                        .withInitiatingPartitionGroup(message.getPartitionGroupConfiguration() == null
                                ? null : message.getPartitionGroupConfiguration().getPartitionGroupName())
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
        if (disableTranslate || Objects.isNull(messageV2.getContext())) {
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
        TranslateClient translateClient = null;
        if (context instanceof DnpContextRx) {
            translateClient = ((DnpContextRx) context).translate();
        } else if (context instanceof DnpContextJs) {
            translateClient = ((DnpContextJs) context).contextRx().translate();
        }
        return translateClient;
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
     * @param moduleContext          Module Context to retrieve app config
     * @param wasHandlerInvoked     Indicate whether the handler was invoked or not
     * @return Single Message
     */
    private static Single<Message> createMpfErrorMessage(ContextLogger logger, String messageService,
                                                        Message messageInError,
                                                        Message originalRequestMessage, Message latestRequestMessage,
                                                        HeadersInternalRequestHeaderV2 updatedHeader,
                                                        Optional<TranslateClient> translateClient,
                                                        int currentRetryCount, Throwable error,
                                                        ModuleContext moduleContext, boolean wasHandlerInvoked) {
        return createMpfErrorResponseMessage(logger, messageService, false, messageInError,
                originalRequestMessage, latestRequestMessage, updatedHeader,
                translateClient, currentRetryCount, error, moduleContext, wasHandlerInvoked);
    }

    /**
     * Creates the error message to be published back to the configured dead letter queue (DLQ).
     * As messages being sent to the DLQ will not be uploaded to S3, the initiatingPayload field of the error payload
     * will be removed to reduce the size of the kafka message.
     *
     * @param logger         ContextLogger
     * @param messageInError Message that errored
     * @param error          Throwable error encountered
     * @param mpfs3Helper    MPF S3 helper
     * @param moduleContext  Module Context to retrieve app config
     * @param dlqTopicName   Name of DLQ topic configured for app
     * @return Single Message
     */
    public static Single<Message> createMpfErrorMessageForDLQ(ContextLogger logger,
                                                              Message messageInError,
                                                              Throwable error,
                                                              MPFS3Helper mpfs3Helper,
                                                              ModuleContext moduleContext,
                                                              String dlqTopicName) {
        return unwrapMessageIfOutbound(messageInError, mpfs3Helper, logger)
                .flatMap(unwrappedMessage -> createMpfDlqErrorMessage(unwrappedMessage, error, moduleContext,
                        mpfs3Helper, dlqTopicName, logger)
                .map(dlqMessage -> updateRegionsForDLQErrorResponse(unwrappedMessage, dlqMessage)));
    }

    /**
     * Creates the error message to be published back to the configured dead letter queue (DLQ).
     * As messages being sent to the DLQ will not be uploaded to S3, the initiatingPayload field of the error payload
     * will be removed to reduce the size of the kafka message.
     *
     * @param logger         ContextLogger
     * @param messageInError Message that errored
     * @param error          Throwable error encountered
     * @param mpfs3Helper    MPF S3 helper
     * @param moduleContext  Module Context to retrieve app config
     * @return Single Message
     */
    public static Single<Message> createMpfErrorMessageForDLQLegacy(ContextLogger logger,
                                                              Message messageInError,
                                                              Throwable error,
                                                              MPFS3Helper mpfs3Helper,
                                                              ModuleContext moduleContext) {
        return unwrapMessageIfOutbound(messageInError, mpfs3Helper, logger)
                .flatMap(unwrappedMessage -> {
                    Single<Message> errorMessage;
                    if (unwrappedMessage.getMessageClass() == MPFMessageClass.FACT) {
                        errorMessage = createMpfErrorFactMessage(logger, unwrappedMessage,
                                Optional.empty(), error, moduleContext);
                    } else {
                        // DLQ message will only be saved to kafka and will null out the initiating payload and s3
                        // details to meet kafka record size limit
                        errorMessage = createMpfErrorResponseMessage(logger, unwrappedMessage.getMessageService(),
                                true, unwrappedMessage, unwrappedMessage, unwrappedMessage,
                                messageInError.getContext().getHeaders(), Optional.empty(),
                                0, error, moduleContext, true)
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
     * @param isMessageForDlq        True if error response is being sent to (legacy) DLQ. False otherwise.
     * @param messageInError         Message that errored
     * @param originalRequestMessage Original version of request message corresponding to the response message
     * @param latestRequestMessage   Latest version of request message corresponding to the response message
     * @param translateClient        Translate Client
     * @param currentRetryCount      Current retry iteration to publish error message for
     * @param error                  Throwable error encountered
     * @param moduleContext          Module Context
     * @param wasHandlerInvoked      Indicate whether the handler was invoked
     * @return Single Message
     */
    private static Single<Message> createMpfErrorResponseMessage(ContextLogger logger, String messageService,
                                                                 boolean isMessageForDlq, Message messageInError,
                                                                 Message originalRequestMessage,
                                                                 Message latestRequestMessage,
                                                                 HeadersInternalRequestHeaderV2 updatedHeader,
                                                                 Optional<TranslateClient> translateClient,
                                                                 int currentRetryCount, Throwable error,
                                                                 ModuleContext moduleContext,
                                                                 boolean wasHandlerInvoked) {
        boolean isMessageInErrorResponse = messageInError.getMessageClass().isResponse
                || messageInError.getMessageClass() == MPFMessageClass.ERROR_RESPONSE;
        MessageError messageError = getMessageError(error, moduleContext);
        HeadersInternalRequestHeaderV2 headerToUse = Optional.ofNullable(updatedHeader).orElse(
                messageInError.getContext().getHeaders());
        if (!wasHandlerInvoked) {
            CallStackUtils.pushMessageToCallStack(moduleContext, logger, messageInError, headerToUse);
        }
        String transactionObjectId = StringUtils.isNotBlank(originalRequestMessage.getTransactionObjectId())
                ? originalRequestMessage.getTransactionObjectId()
                : messageInError.getTransactionObjectId();
        logger.info("Inside createMpfErrorResponseMessage transactionObjectId " + transactionObjectId);
        EnvironmentManagerMpfErrorPayloadV2 errorPayload;
        if (StringUtils.isNotBlank(transactionObjectId)) {
            logger.info("Inside createMpfErrorResponseMessage if loop");
            errorPayload = getMPFErrorPayload(
                    messageInError,
                    messageError, currentRetryCount);
        } else {
            logger.info("Inside createMpfErrorResponseMessage else loop");
            errorPayload = getMPFErrorPayload(
                    isMessageInErrorResponse ? originalRequestMessage : messageInError,
                    messageError, currentRetryCount);
        }
        logger.info("payload of mpf message is " + errorPayload.getData().getInitiatingPayload());
        if (StringUtils.isBlank(messageInError.getTransactionObjectId())) {
            Try<JsonObject> initiatingPayloadTry =
                    JsonObject.fromJson(errorPayload.getData().getInitiatingPayload());

            if (initiatingPayloadTry.isSuccess()) {
                JsonObject initiatingPayload = initiatingPayloadTry.get();
                JsonObject transactionDetails =
                        (JsonObject) initiatingPayload.getValue(TRANSACTION_DETAILS, null);

                if (transactionDetails != null) {
                    String processStatus = String.valueOf(
                            transactionDetails.getValue(PROCESS_STATUS, EMPTY)
                    );

                    if (TransactionProcessStatus.ERROR.value().equalsIgnoreCase(processStatus)) {
                        initiatingPayload.put(WAS_TRANSACTION_IN_ERROR_STATE, true);
                    }
                }
                errorPayload.getData().setInitiatingPayload(
                        initiatingPayload.toString()
                );
            }
        }
        logger.info("updated payload of mpf message is " + errorPayload.getData().getInitiatingPayload());
        // DLQ error response message
        if (isMessageForDlq) {
            trimLegacyDlqMessagePayload(errorPayload, messageError);
        }
        return MultiRegionMessageUtils.getCurrentTLRegion(logger)
                .flatMap(currentTLRegion -> MessageUtils.getMessageType(getMPFDeciderErrorMessageTypeFQN())
                        .map(redisMessageType -> {
                            Message message = MessageUtils.createResponseMessage(logger,
                                            MPF_DECIDER_ERROR_MESSAGE_TYPE, messageService,
                                            errorPayload, headerToUse, redisMessageType,
                                            originalRequestMessage.getMessageProcessingId(),
                                            originalRequestMessage.getMessageProcessingStartedTime(),
                                            MessageKeyUtils.determineS3MessageKey(originalRequestMessage),
                                            getOriginatingTLRegionFromStack(originalRequestMessage.getStack())
                                                    .orElse(currentTLRegion.orElse(null)),
                                            currentTLRegion.orElse(originalRequestMessage.getDestinationTLRegion()),
                                            // Error response messages use the default partition group
                                            new PartitionGroupConfiguration(),
                                            translateClient,
                                            originalRequestMessage.getStack(),
                                            originalRequestMessage.createMessageRequestDetailForSelf(),
                                            transactionObjectId,
                                            originalRequestMessage.getRetrialConfiguration(),
                                            originalRequestMessage.getParentProcessingId(),
                                            null)
                                    .withRetrialConfiguration(originalRequestMessage.getRetrialConfiguration())
                                    .withCurrentRetryCount(currentRetryCount)
                                    .withMessageError(messageError)
                                    .withStepName(originalRequestMessage.getStepName());
                            if (Objects.nonNull(latestRequestMessage.getS3Details())) {
                                message = message.withS3Details(latestRequestMessage.getS3Details()
                                        .withRequestDetails(message.getS3Details().getRequestDetails()));
                            }
                            return message;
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
                                                             Throwable error, ModuleContext moduleContext) {
        MessageError messageError = getMessageError(error, moduleContext);
        EnvironmentManagerMpfErrorPayloadV2 errorPayload =
                getMPFErrorPayload(messageInError, messageError, 0);
        trimLegacyDlqMessagePayload(errorPayload, messageError);
        return MessageUtils.getMessageType(MPF_FACT_ERROR_MESSAGE_TYPE)
                .map(redisMessageType -> messageInError.clone()
                        .withMessageType(MPF_FACT_ERROR_MESSAGE_TYPE)
                        .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                        .withMessageClass(redisMessageType.getMessageClass())
                        .withMessageError(messageError)
                        .withMessagePublishedTime(MessageUtils.getTimeNow())
                        .withPartitionGroupConfiguration(new PartitionGroupConfiguration())
                        .withPayload(MessageUtils.getPayload(logger, errorPayload, "createMpfErrorFactMessage",
                                translateClient))
                        .withTotalMessageSize(0L));
    }

    /**
     * Create the index DLQ message that will be published to the appropriate DLQ.
     *
     * @param message           Message in error
     * @param error             Encountered Error
     * @param moduleContext     ModuleContext
     * @param mpfs3Helper       MPF S3 Helper
     * @param dlqTopicName      Name of DLQ topic
     * @param logger            Context Logger
     * @return  Single Message
     */
    private static Single<Message> createMpfDlqErrorMessage(Message message, Throwable error,
                                                            ModuleContext moduleContext, MPFS3Helper mpfs3Helper,
                                                            String dlqTopicName,
                                                            ContextLogger logger) {
        return MessageUtils.getMessageType(INDEX_DLQ_MESSAGE_TYPE_V_1).map(redisMsgType -> {
            MpfDlqManagerIndexDlqMessageTypeDefV1 payload =
                    getDlqMMessagePayload(message, error, moduleContext, dlqTopicName);
            String messageProcessingId = String.format("%s-%s-%s", message.getMessageType(), DLQ_FACT, Guid.type1());
            return message.clone()
                    .withS3MessageFile(messageProcessingId)
                    .withBypassS3(Boolean.TRUE.equals(redisMsgType.getBypassS3()))
                    .withMessageProcessingId(messageProcessingId)
                    .withMessageType(INDEX_DLQ_MESSAGE_TYPE_V_1)
                    .withMessageService(null)
                    .withPayloadSchemaName(INDEX_DLQ_MESSAGE_SCHEMA_V_1)
                    .withMessageClass(redisMsgType.getMessageClass())
                    .withMessagePublishedTime(MessageUtils.getTimeNow())
                    .withPartitionGroupConfiguration(new PartitionGroupConfiguration())
                    .withPayload(MessageUtils.getPayload(logger, payload, "createMpfDlqErrorPayload",
                            Optional.empty()))
                    .withStack(Collections.emptyList())
                    .withTotalMessageSize(0L);
        }).map(MessageKeyUtils::populateS3MessageKeyForSelf);
    }

    /**
     * Get the payload object for the index DLQ message.
     *
     * @param message               Message in error
     * @param error                 Encountered error
     * @param moduleContext         ModuleContext
     * @param dlqTopicName          Name of DLQ
     * @return  populated MpfDlqManagerIndexDlqMessageTypeDefV1
     */
    private static MpfDlqManagerIndexDlqMessageTypeDefV1 getDlqMMessagePayload(Message message,
                                                                               Throwable error,
                                                                               ModuleContext moduleContext,
                                                                               String dlqTopicName) {
        return new MpfDlqManagerIndexDlqMessageTypeDefV1().withData(new com.tracelink.dnp.pojos.mpfdlqmanager
                        .indexdlqmessagetypedefv1.Data().withMessageFilePreSignedUrl(message.getS3MessageKey())
                        .withDlqMessage(new DlqMessage()
                                .withMessageFailedAtApplication(moduleContext.getApplicationName())
                                .withMessageFailedAtTimestamp(MessageUtils.getTimeNow())
                                .withExceptionClass(error.getClass().getCanonicalName())
                                .withErrorMessage(error.getMessage())
                                .withDlqTopicName(dlqTopicName)
                                .withMessageType(message.getMessageType())
                                .withMessageService(StringUtils.isNotBlank(message.getMessageService())
                                        ? message.getMessageService()
                                        : UNKNOWN_MSG_SERVICE)
                                .withMessageClass(DlqMessage.MessageClass
                                        .fromValue(message.getMessageClass().toString()))
                                .withMessageProcessingIdentifier(message.getMessageProcessingId())
                                .withMpfS3MessageKey(message.getS3MessageKey())
                                .withPublishingApplication(message.getContext().getHeaders().getContext().getAppName())
                                .withMessagePublishedTimestamp(message.getMessagePublishedTime())
                                .withOwnerIdentifier(message.getContext().getPublishingOwnerId())
                                .withContextualOwnerIdentifier(message.getContext().getHeaders().getContextualOwner())))
                .withOwnerId(message.getContext().getPublishingOwnerId())
                .withContextualOwnerId(message.getContext().getHeaders().getContextualOwner());
    }

    /**
     * Get MessageError object from Throwable.
     *
     * @param err           Throwable to build from
     * @param moduleContext Module Context to retrieve app config
     * @return MessageError obj
     */
    public static MessageError getMessageError(Throwable err, ModuleContext moduleContext) {
        MessageError messageError = new MessageError()
                .withErrorMessage(StringUtils.isNotEmpty(err.getMessage())
                        ? err.getMessage()
                        : err.getClass().getSimpleName())
                .withIsRetryableError(!shouldFailImmediately(err, moduleContext))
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

    /**
     * Trim any fields not needed to find or replay legacy DLQ messages.
     *
     * @param errorPayload Error payload of legacy DLQ message to trim
     * @param messageError Message error to trim
     */
    private static void trimLegacyDlqMessagePayload(EnvironmentManagerMpfErrorPayloadV2 errorPayload,
                                                    MessageError messageError) {
        String errorMessage = errorPayload.getData().getErrorMessage();
        if (errorMessage.length() > MAX_LEGACY_DLQ_ERROR_MESSAGE_LENGTH) {
            String trimmedErrorMessage = errorMessage.substring(0, MAX_LEGACY_DLQ_ERROR_MESSAGE_LENGTH) + "...";
            errorPayload.getData().setErrorMessage(trimmedErrorMessage);
            messageError.setErrorMessage(trimmedErrorMessage);
        }
        messageError.setErrorArgs(null);
        messageError.setErrorLocalizationKey(null);
        errorPayload.getData().setErrorArgs(null);
        errorPayload.getData().setInitiatingPayload(null);
        errorPayload.getData().setContextVariables(null);
        errorPayload.getData().setErrorLocalizationKey(null);
        errorPayload.getData().setProcessNetworkId(null);
        errorPayload.getData().setInitiatingStepName(null);
    }

    /**
     * Determines wait interval for retries based on current retry and the backoff configuration.
     *
     * @param context          Context to get the appConfig
     * @param errorHandler          Handler to calculate interval
     * @param currentRetryCount     current retry to use for calculating wait time.
     * @param parkBackoffInSeconds  backoff to use for calculating wait time
     * @param singleMessage         error message or message that failed
     * @return                      long value of the wait interval in seconds.
     */
    public static long calculateWaitIntervalSecs(TLContext context, TLErrorMessageHandlerRxV2 errorHandler,
                                                 int currentRetryCount, long parkBackoffInSeconds,
                                                 SingleMessage singleMessage) {
        boolean linearBackoffConfig = DEFAULT_USE_LINEAR_BACKOFF;
        long maxBackoffInSeconds = DEFAULT_MAX_BACKOFF_IN_SECONDS;
        if (context instanceof DnpContextRx) {
            linearBackoffConfig = ((DnpContextRx)context).configuration()
                    .getValue(USE_LINEAR_BACKOFF, DEFAULT_USE_LINEAR_BACKOFF, Boolean.class);
            maxBackoffInSeconds = ((DnpContextRx)context).configuration()
                    .getValue(MAX_BACKOFF_IN_SECONDS, DEFAULT_MAX_BACKOFF_IN_SECONDS, Long.class);
        } else if (context instanceof DnpContextJs) {
            linearBackoffConfig = (boolean)((DnpContextJs)context).configuration().getConfigMap()
                    .getOrDefault(USE_LINEAR_BACKOFF, DEFAULT_USE_LINEAR_BACKOFF);
            maxBackoffInSeconds = ((Number)((DnpContextJs)context).configuration().getConfigMap()
                    .getOrDefault(MAX_BACKOFF_IN_SECONDS, DEFAULT_MAX_BACKOFF_IN_SECONDS)).longValue();
        }
        long waitInterval;
        if (linearBackoffConfig) {
            waitInterval = currentRetryCount * 2 * parkBackoffInSeconds;
        } else {
            waitInterval = errorHandler.calculateWaitIntervalSecs(singleMessage, currentRetryCount,
                    parkBackoffInSeconds);
        }
        if (waitInterval > maxBackoffInSeconds) {
            waitInterval = maxBackoffInSeconds;
        }
        return waitInterval;
    }

    /**
     * Uploads a single message to S3.
     *
     * @param messageV2 MPF Intermediate Message
     * @param mpfS3Helper utility for S3 operations
     *
     * @return Completable
     */
    private static Completable uploadMessageToS3(MPFIntermediateMessageV2 messageV2,
                                                MPFS3Helper mpfS3Helper) {
        Message message = messageV2.getMessage();
        if (!doesMessageFileExistInS3(message)) {
            return Json.encode(message).toSingle()
                    .flatMap(encodedMsg -> mpfS3Helper.saveMPFMessageToS3(
                            message,
                            MessageKeyUtils.determineS3MessageKey(message)
                    ))
                    .ignoreElement()
                    .doOnError(error -> messageV2.getContextLogger().error(
                            String.format("Failed to upload message file to S3 with message key: %s",
                                    message.getS3MessageKey()),
                            error))
                    .onErrorComplete();
        }
        return Completable.complete();
    }

    /**
     * Parses the given error message and returns a sanitized one without the URL present
     *
     * @param errMessage  Error message
     * @param url         URL to be removed from error message
     * @return Sanitized error message
     */
    public static String sanitizeMessage(String errMessage, String url) {
        if (Objects.isNull(errMessage)) {
            return null;
        }
        if (Objects.nonNull(url)) {
            errMessage = errMessage.replaceAll(Pattern.quote(url), "[REDACTED]");
        }
        return errMessage;
    }

    /**
     * Recreates the original throwable with the given sanitized message
     *
     * @param original          The original error that was thrown
     * @param sanitizedMessage  URL to be removed from error message
     * @return Sanitized throwable
     */
    public static Throwable recreateWithSanitizedMessage(Throwable original, String sanitizedMessage) {
        try {
            Constructor<? extends Throwable> ctor = original.getClass().getConstructor(String.class);
            Throwable recreated = ctor.newInstance(sanitizedMessage);
            recreated.setStackTrace(original.getStackTrace());
            return recreated;
        } catch (Exception e) {
            // Fallback safely
            Throwable fallback = new RuntimeException(sanitizedMessage);
            fallback.setStackTrace(original.getStackTrace());
            return fallback;
        }
    }
}
