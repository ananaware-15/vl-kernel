/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageFlowState;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageRequestDetail;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.tracelink.dnp.api.context.messages.MPFMessageClass.ACTIVITY_RESPONSE;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.DECIDER_RESPONSE;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.ERROR_RESPONSE;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.MESSAGEFLOW_RESPONSE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.updateProcessNetworkIdIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.validateMessageOptions;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_REQUEST_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_REQUEST_TYPE;

/**
 * Util class for decider message
 * Created by itopping 22Dec2021
 */
public class RequestMessageUtils {

    /**
     * Generate the ID for the message
     *
     * @param messageService Message service of the message
     * @param guid           Randomly generated GUID for the message
     * @return Full message processing ID
     */
    private static String generateRequestId(String messageService, String guid) {
        return String.format("%s-%s-%s", messageService, "PROCESS", guid);
    }

    /**
     * Validate Request message
     *
     * @param messageType    - message type
     * @param messageService - destination message service
     * @param payload        - payload
     * @return Completable
     */
    public static Completable validateRequest(String messageType, String messageService, TLObject payload) {
        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return validateEmptyRequestFields(messageType, messageService, payload)
                .andThen(Single.defer(() -> mpfConfigRetriever.getConfigForMessageType(messageType)
                        .flatMap(existingMessageType -> (null != existingMessageType.getMessageClass()
                                && !MPFMessageClass.valueOf(existingMessageType.getMessageClass().name()).isRequest)
                                ? Single.error(new MPFBadRequestException("Invalid messageType "
                                + existingMessageType.getMessageTypeFqn() + " for sending request."))
                                : mpfConfigRetriever.getConfigForMessageService(messageService))))
                .flatMapCompletable(existingMessageService -> validateRequestMessageService(existingMessageService,
                        "Message service '%s' to send request is not valid, "
                                + "should be decider or activity message service"));
    }

    /**
     * Validate a Request message being sent as a response from a message handler
     *
     * @param messageType    - message type
     * @param messageService - destination message service
     * @param payload        - payload
     * @return Completable
     */
    public static Completable validateActivityResponseMessage(String messageType, String messageService,
                                                              TLObject payload) {
        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return validateEmptyRequestFields(messageType, messageService, payload)
                .andThen(Single.defer(() -> mpfConfigRetriever.getConfigForMessageType(messageType)
                        .flatMap(existingMessageType -> (null != existingMessageType.getMessageClass()
                                && existingMessageType.getMessageClass() != MessageType.MessageClass.ACTIVITY_RESPONSE)
                                ? Single.error(new MPFBadRequestException("Invalid messageType "
                                + existingMessageType.getMessageTypeFqn() + " for activity handler response."))
                                : mpfConfigRetriever.getConfigForMessageService(messageService))))
                .flatMapCompletable(existingMessageService -> validateResponseMessageService(existingMessageService,
                        "Message service '%s' to send activity response is not valid, "
                                + "should be decider message service"));
    }

    /**
     * Validate fields and set messageService on outgoing response message.
     *
     * @param contextLogger            -ContextLogger
     * @param requestMessageV2         -Request message to serve as response
     * @param stackEntryMessageService -Message service of caller
     * @return Completable
     */
    public static Completable validateAndSetDeciderResponseFields(ContextLogger contextLogger,
                                                                  TLRequestMessageV2 requestMessageV2,
                                                                  String stackEntryMessageService) {
        return Completable.fromCallable(() -> {
            if (StringUtils.isBlank(requestMessageV2.getMessageType())) {
                throw new IllegalArgumentException("messageType on outgoing response is empty");
            } else if (requestMessageV2.getPayload() == null) {
                throw new IllegalArgumentException("payload on outgoing response is empty");
            } else if (StringUtils.isNotBlank(requestMessageV2.getMessageService())
                    && !requestMessageV2.getMessageService().equals(stackEntryMessageService)) {
                contextLogger.warn("Message service {} was specified on the response payload. This value will "
                                + "be ignored and the message service of the caller, {}, will be used",
                        requestMessageV2.getMessageService(),
                        stackEntryMessageService);
            }
            requestMessageV2.setMessageService(stackEntryMessageService);
            contextLogger.debug(() -> "Setting messageService, " + stackEntryMessageService
                    + ", from stack on outgoing response message");
            return Completable.complete();
        }).andThen(Completable.defer(() -> RequestMessageUtils
                .validateDeciderResponseMessage(requestMessageV2.getMessageType(), stackEntryMessageService)));
    }

    /**
     * Validate a Request message being sent as a response from a message handler
     *
     * @param messageType    - message type
     * @param messageService - destination message service
     * @return Completable
     */
    public static Completable validateDeciderResponseMessage(String messageType, String messageService) {
        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return mpfConfigRetriever.getConfigForMessageType(messageType)
                .flatMap(existingMessageType -> checkInvalidDeciderResponseClass(existingMessageType)
                        ? Single.error(new MPFBadRequestException("Invalid messageType "
                        + existingMessageType.getMessageTypeFqn() + " for decider handler response."))
                        : mpfConfigRetriever.getConfigForMessageService(messageService))
                .flatMapCompletable(existingMessageService -> validateResponseMessageService(existingMessageService,
                        "Message service '%s' to send decider response is not valid, "
                                + "should be decider message service"));
    }

    /**
     * Checks if the message class is not decider response or messageFlow response.
     *
     * @param existingMessageType Type to examine
     * @return true if not decider or messageFlow response class
     */
    private static boolean checkInvalidDeciderResponseClass(MessageType existingMessageType) {
        return null != existingMessageType.getMessageClass()
                && !(existingMessageType.getMessageClass() == MessageType.MessageClass.DECIDER_RESPONSE
                || existingMessageType.getMessageClass() == MessageType.MessageClass.MESSAGEFLOW_RESPONSE);
    }

    /**
     * Validates that the basic fields for a request message aren't empty.
     *
     * @param messageType    Message type
     * @param messageService Message service
     * @param payload        Payload
     * @return Completable
     */
    private static Completable validateEmptyRequestFields(String messageType, String messageService, TLObject payload) {
        if (StringUtils.isEmpty(messageType)) {
            return Completable.error(new IllegalArgumentException("messageType on outgoing request is empty"));
        } else if (StringUtils.isEmpty(messageService)) {
            return Completable.error(new IllegalArgumentException("messageService on outgoing request is empty"));
        } else if (payload == null) {
            return Completable.error(new IllegalArgumentException("payload on outgoing request is empty"));
        }
        return Completable.complete();
    }

    /**
     * Validates a request's message service, to make sure it has a Decider or Activity service
     *
     * @param messageService Service to validate
     * @param errorString    Error message for if the service is invalid
     * @return Completable
     */
    private static Completable validateRequestMessageService(MessageService messageService,
                                                             String errorString) {
        String messageServiceType = messageService.getMessageServiceType();
        return !(MessageUtils.DECIDER_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)
                || MessageUtils.ACTIVITY_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType))
                ? Completable.error(new MPFBadRequestException(String.format(errorString, messageServiceType)))
                : Completable.complete();
    }

    /**
     * Validates a response's message service, to make sure it has a Decider service
     *
     * @param messageService Service to validate
     * @param errorString    Error message for if the service is invalid
     * @return Completable
     */
    private static Completable validateResponseMessageService(MessageService messageService,
                                                              String errorString) {
        String messageServiceType = messageService.getMessageServiceType();
        return !(MessageUtils.DECIDER_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType))
                ? Completable.error(new MPFBadRequestException(String.format(errorString, messageServiceType)))
                : Completable.complete();
    }

    /**
     * The method to create a v2 Request message from an executed timer.
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param messageService  - message service
     * @param payload         - payload
     * @param header          - Headers for the message being created
     * @param translateClient - translateClient
     * @param stack           - message stack
     * @param timerHolder     - timer message holder
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createRequestFromTimer(ContextLogger logger, String messageType,
                                                         String messageService, TLObject payload,
                                                         HeadersInternalRequestHeaderV2 header,
                                                         Optional<TranslateClient> translateClient,
                                                         List<MessageStackEntry> stack,
                                                         TimerRequestHolder timerHolder) {

        MessageRetrialConfiguration retrialConfig = new MessageRetrialConfiguration()
                .withMaxRetryCount(timerHolder.getMaxRetryCount())
                .withParkBackOffInSeconds(timerHolder.getParkBackOffInSeconds());
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateRequestId(messageService, guid);
                            return MessageUtils.createTimerRequestMessage(logger, messageType,
                                            messageService, payload,
                                            MessageUtils.createTimerMessageInternalRequestHeader(
                                                    header, timerHolder),
                                            redisMessageType, messageProcessingId, translateClient,
                                            stack, timerHolder)
                                    .withRetrialConfiguration(retrialConfig);
                        }
                );
    }

    /**
     * Update the child list for the parent of a request message that was delayed using an MPF timer.
     *
     * @param logger         context logger
     * @param requestMessage request message being sent
     * @param mpfs3Helper    mpf s3 helper
     * @param s3Client       worldview s3 client
     * @return Single of the request message.
     */
    public static Single<Message> updateChildListForRequestCreatedFromTimer(ContextLogger logger,
                                                                            Message requestMessage,
                                                                            MPFS3Helper mpfs3Helper,
                                                                            S3ClientRx s3Client) {
        if (requestMessage.getStack().isEmpty()) {
            return Single.just(requestMessage);
        }
        MessageStackEntry parentMessageStackEntry = requestMessage.getStack().get(requestMessage.getStack().size() - 1);
        return mpfs3Helper.getAndDecodeS3File(parentMessageStackEntry.getMessageProcessingId(),
                        parentMessageStackEntry.getMessageProcessingStartedTime(),
                        parentMessageStackEntry.getOwnerId(requestMessage.getContext().getHeaders()
                                .getContextualOwner()),
                        s3Client, logger)
                .flatMap(parentMessage -> {
                    parentMessage.getS3Details().getChildList()
                            .add(MessageChildListEntry.convertToChildListEntry(requestMessage));
                    logger.debug("Writing children to messageProcessingId: {}", parentMessage.getMessageProcessingId());
                    return mpfs3Helper.saveMPFMessageToS3(parentMessage,
                            parentMessageStackEntry.getOwnerId(requestMessage.getContext().getHeaders()
                                    .getContextualOwner()), parentMessage.getMessageProcessingId(),
                            parentMessage.getMessageProcessingStartedTime(),
                            parentMessageStackEntry.getDataspace(requestMessage.getContext().getHeaders()
                                    .getDataspace()), true, s3Client);
                }).flatMap(ign -> Single.just(requestMessage));
    }

    /**
     * Get the message stack for a request message getting sent after processing the given message.
     *
     * @param processedIntermediateMessage Processed message that is sending the request message to get the stack for.
     * @return The message stack for a new request message sent from the given processed message.
     */
    public static List<MessageStackEntry> getUpdatedStackForRequestMessage(MPFIntermediateMessageV2
                                                                                   processedIntermediateMessage) {
        Message processedMessage = processedIntermediateMessage.getMessage();
        List<MessageStackEntry> stack = processedMessage.getStack().stream().map(MessageStackEntry::copy)
                .collect(Collectors.toList());
        if (!(stack.size() > 0
                && (processedMessage.getMessageClass() == ACTIVITY_RESPONSE
                || processedMessage.getMessageClass() == DECIDER_RESPONSE
                || processedMessage.getMessageClass() == MESSAGEFLOW_RESPONSE
                || processedMessage.getMessageClass() == ERROR_RESPONSE))) {
            addMessageStackEntry(processedIntermediateMessage, processedMessage, stack);
        } else {
            // If receiving a response, the caller is in the stack but should update its message type
            stack.add(stack.remove(stack.size() - 1).withMessageType(processedMessage.getMessageType()));
        }
        return stack;
    }

    /**
     * Add entry to stack based on the processed message.
     *
     * @param mpfIntermediateMessage Intermediate
     * @param processedMessage       Message that was processed
     * @param stack                  Stack
     */
    private static void addMessageStackEntry(MPFIntermediateMessageV2 mpfIntermediateMessage, Message processedMessage,
                                             List<MessageStackEntry> stack) {
        stack.add(new MessageStackEntry()
                .withMessageProcessingId(processedMessage.getMessageProcessingId())
                .withMessageType(processedMessage.getMessageType())
                .withMessageService(processedMessage.getMessageService())
                .withMessagePublishedTime(processedMessage.getMessagePublishedTime())
                .withMessageProcessingStartedTime(processedMessage.getMessageProcessingStartedTime())
                .withOwnerId(processedMessage.getContext().getPublishingOwnerId(processedMessage.getContext()
                        .getHeaders().getContextualOwner()))
                .withApplicationOwnerId(processedMessage.getContext().getHeaders().getContext().getOwnerId())
                .withDataspace(processedMessage.getContext().getHeaders().getDataspace())
                .withOriginatingApplication(mpfIntermediateMessage.getUpdatedHeader().getContext()
                        .getAppName()));
    }

    /**
     * The method to create a Message instance for send request message
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param messageService  - message service
     * @param payload         - payload
     * @param header          - Headers for the message being created
     * @param translateClient - translateClient
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createRequestMessage(ContextLogger logger, String messageType, String messageService,
                                                       TLObject payload, HeadersInternalRequestHeaderV2 header,
                                                       Optional<TranslateClient> translateClient) {
        return createRequestMessage(logger, messageType, messageService, payload, header,
                translateClient, new ArrayList<>(), new MessageOptions(), null);
    }


    /**
     * The method to create a Message instance for send request message
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param messageService  - message service
     * @param payload         - payload
     * @param header          - Headers for the message being created
     * @param translateClient - translateClient
     * @param messageOptions  - Message config options
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createRequestMessage(ContextLogger logger, String messageType, String messageService,
                                                       TLObject payload, HeadersInternalRequestHeaderV2 header,
                                                       Optional<TranslateClient> translateClient,
                                                       MessageOptions messageOptions) {
        return createRequestMessage(logger, messageType, messageService, payload, header,
                translateClient, new ArrayList<>(), messageOptions, null);
    }

    /**
     * The method to create a Message instance for send request message
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param messageService  - message service
     * @param payload         - payload
     * @param header          - Headers for the message being created
     * @param translateClient - translateClient
     * @param stack           - message stack to persist
     * @param messageOptions  - Message config options
     * @param messageFlow     - Message flow info
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createRequestMessage(ContextLogger logger, String messageType, String messageService,
                                                       TLObject payload, HeadersInternalRequestHeaderV2 header,
                                                       Optional<TranslateClient> translateClient,
                                                       List<MessageStackEntry> stack,
                                                       MessageOptions messageOptions, MessageFlowState messageFlow) {
        return Completable.fromCallable(() -> {
            validateMessageOptions(messageOptions);
            populateRetrialDefaultsIfNeeded(messageOptions);
            updateProcessNetworkIdIfNeeded(header, messageOptions);
            return Completable.complete();
        }).andThen(Single.defer(() -> MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateRequestId(messageService, guid);
                            return MessageUtils.createMessage(logger, messageType, messageService, payload, header,
                                            redisMessageType, messageProcessingId, translateClient, stack, messageFlow)
                                    .withRetrialConfiguration(messageOptions.getRetrialConfiguration());
                        }
                )));
    }

    /**
     * The method to create a Multi-Region Message instance for send request message
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param messageService  - message service
     * @param payload         - payload
     * @param header          - Headers for the message being created
     * @param translateClient - translateClient
     * @param stack           - message stack to persist
     * @param messageOptions  - Message config options
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createOutboundMpfRequestMessage(ContextLogger logger, String messageType,
                                                                  String messageService, TLObject payload,
                                                                  HeadersInternalRequestHeaderV2 header,
                                                                  Optional<TranslateClient> translateClient,
                                                                  List<MessageStackEntry> stack,
                                                                  AdminMessageOptions messageOptions) {
        return Completable.fromCallable(() -> {
            validateMessageOptions(messageOptions);
            populateRetrialDefaultsIfNeeded(messageOptions);
            updateProcessNetworkIdIfNeeded(header, messageOptions);
            return Completable.complete();
        }).andThen(Single.defer(() -> MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateRequestId(messageService, guid);
                            return MessageUtils.createMessage(logger, messageType, messageService, payload, header,
                                            redisMessageType, messageProcessingId, translateClient, stack)
                                    .withRetrialConfiguration(messageOptions.getRetrialConfiguration());
                        }
                ).flatMap(requestMessage -> Json.encode(requestMessage).toSingle().flatMap(requestJson ->
                        createRequestMessage(logger, FORWARDING_REQUEST_TYPE, FORWARDING_REQUEST_SERVICE,
                                new ForwardingOutboundMpfMessageV1().withData(
                                        new Data().withAppS3Message(requestJson)
                                                .withDestinationTLRegion(messageOptions.getDestinationRegion())),
                                header, translateClient)))));
    }

    /**
     * Populate the retry configuration with default values if none are specified.
     *
     * @param messageOptions message options object to set defaults on
     */
    private static void populateRetrialDefaultsIfNeeded(MessageOptions messageOptions) {
        if (null == messageOptions.getRetrialConfiguration()) {
            messageOptions.setRetrialConfiguration(new MessageRetrialConfiguration());
        }
        if (messageOptions.getRetrialConfiguration().getParkBackOffInSeconds() <= 0) {
            messageOptions.getRetrialConfiguration()
                    .setParkBackOffInSeconds(EnvironmentUtils.getDefaultParkMessageBackoffSeconds());
        }
        if (messageOptions.getRetrialConfiguration().getMaxRetryCount() <= 0) {
            messageOptions.getRetrialConfiguration()
                    .setMaxRetryCount(EnvironmentUtils.getDefaultParkMessageMaxRetryCount());
        }
    }

    /**
     * The method to create a Message instance for response from a request message.
     *
     * @param logger                       - contextLogger to log errors
     * @param messageType                  - message type
     * @param messageService               - message service
     * @param payload                      - payload
     * @param messageProcessingId          - Message processing id for the request message this response is for
     * @param messageProcessingStartedTime - UTC Time that message processing started for the message to create
     * @param header                       - Headers for the message being created
     * @param translateClient              - translateClient
     * @param stack                        - message stack to persist
     * @param messageRequestDetail         - message request details to preserve
     * @param requestS3MessageKey          - s3MessageKey of request message where response will be stored
     * @param messageFlow                  - Workflow states for message
     * @return Message object for sending an MPF response
     */
    public static Single<Message> createResponseMessage(ContextLogger logger, String messageType, String messageService,
                                                        TLObject payload, String messageProcessingId,
                                                        long messageProcessingStartedTime,
                                                        HeadersInternalRequestHeaderV2 header,
                                                        Optional<TranslateClient> translateClient,
                                                        List<MessageStackEntry> stack,
                                                        MessageRequestDetail messageRequestDetail,
                                                        String requestS3MessageKey, MessageFlowState messageFlow) {
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> MessageUtils.createResponseMessage(logger, messageType, messageService,
                                payload, header, redisMessageType, messageProcessingId, messageProcessingStartedTime,
                                requestS3MessageKey, translateClient, stack, messageRequestDetail, messageFlow));
    }

}
