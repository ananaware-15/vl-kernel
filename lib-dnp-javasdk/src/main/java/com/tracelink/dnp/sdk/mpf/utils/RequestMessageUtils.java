/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageRequestDetail;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageHistoryEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.ActionFetchMessageServiceMessageServiceTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev5.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.populateRetrialDefaultsIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.trimLicensePlate;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.trimStack;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.updateBusinessObjectIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.updateProcessNetworkIdIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.validateMessageOptions;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.getOriginatingTLRegionFromStack;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INVALID_ORIGINATING_REGION_FOR_REQUEST;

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
                        .flatMap(existingMessageType -> validateMessageType(
                                messageService, mpfConfigRetriever, existingMessageType))))
                .flatMapCompletable(existingMessageService -> validateRequestMessageService(existingMessageService,
                        "Message service '%s' to send request is not valid, "
                                + "should be decider or activity message service"));
    }

    private static Single<ActionFetchMessageServiceMessageServiceTypeDef> validateMessageType(
            String messageService, MPFConfigRetriever mpfConfigRetriever,
            ActionFetchMessageTypeMessageTypeTypeDef existingMessageType) {
        MPFMessageClass messageClass = null != existingMessageType.getMessageClass()
                ? MPFMessageClass.valueOf(existingMessageType.getMessageClass().name())
                : null;
        return (Objects.nonNull(messageClass) && !messageClass.isRequest)
                ? Single.error(new MPFBadRequestException("Invalid messageType "
                + existingMessageType.getMessageTypeFqn() + " for sending request."))
                : mpfConfigRetriever.getConfigForMessageService(messageService);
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
                                && (existingMessageType.getMessageClass()
                                    != ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.ACTIVITY_RESPONSE
                        && existingMessageType.getMessageClass()
                                    != ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.TRANSACTION_RESPONSE))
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
                throw new MPFIllegalArgumentException("messageType on outgoing response is empty");
            } else if (requestMessageV2.getPayload() == null) {
                throw new MPFIllegalArgumentException("payload on outgoing response is empty");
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
     * Checks if the message class is not decider response or transaction response.
     *
     * @param existingMessageType Type to examine
     * @return true if not decider or transaction response class
     */
    private static boolean checkInvalidDeciderResponseClass(
            ActionFetchMessageTypeMessageTypeTypeDef existingMessageType) {
        return null != existingMessageType.getMessageClass()
                && !(existingMessageType.getMessageClass()
                    == ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.DECIDER_RESPONSE
                || existingMessageType.getMessageClass()
                    == ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.TRANSACTION_RESPONSE);
    }

    /**
     * Validates that the basic fields for a request message aren't empty.
     *
     * @param messageType    Message type
     * @param messageService Message service
     * @param payload        Payload
     * @return Completable
     */
    public static Completable validateEmptyRequestFields(String messageType, String messageService, TLObject payload) {
        if (StringUtils.isEmpty(messageType)) {
            return Completable.error(new MPFIllegalArgumentException("messageType on outgoing request is empty"));
        } else if (StringUtils.isEmpty(messageService)) {
            return Completable.error(new MPFIllegalArgumentException("messageService on outgoing request is empty"));
        } else if (payload == null) {
            return Completable.error(new MPFIllegalArgumentException("payload on outgoing request is empty"));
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
    private static Completable validateRequestMessageService(
            ActionFetchMessageServiceMessageServiceTypeDef messageService, String errorString) {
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
    private static Completable validateResponseMessageService(
            ActionFetchMessageServiceMessageServiceTypeDef messageService, String errorString) {
        String messageServiceType = messageService.getMessageServiceType();
        return !(MessageUtils.DECIDER_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType))
                ? Completable.error(new MPFBadRequestException(String.format(errorString, messageServiceType)))
                : Completable.complete();
    }

    /**
     * The method to create a v2 Request message from an executed timer.
     *
     * @param logger           - contextLogger to log errors
     * @param header           - Headers for the message being created
     * @param translateClient  - translateClient
     * @param stack            - message stack
     * @param timerHolder      - timer message holder
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createRequestFromTimer(ContextLogger logger,
                                                         HeadersInternalRequestHeaderV2 header,
                                                         Optional<TranslateClient> translateClient,
                                                         List<MessageStackEntry> stack,
                                                         TimerRequestHolder timerHolder) {

        return MessageUtils.getMessageType(timerHolder.getMessageType())
                .flatMap(redisMessageType -> {
                    HeadersInternalRequestHeaderV2 requestHeader =
                            MessageUtils.createTimerMessageInternalRequestHeader(header, timerHolder);

                    MessageRetrialConfiguration retrialConfig = new MessageRetrialConfiguration()
                            .withMaxRetryCount(timerHolder.getMaxRetryCount())
                            .withParkBackOffInSeconds(timerHolder.getParkBackOffInSeconds());

                    String messageProcessingId;
                    if (StringUtils.isBlank(timerHolder.getMessageKey())) {
                        messageProcessingId = generateRequestId(timerHolder.getMessageService(), Guid.type1());
                    } else {
                        String[] keySplit = timerHolder.getMessageKey().split("/");
                        messageProcessingId = keySplit[keySplit.length - 1];
                    }

                    return MessageUtils.createTimerRequestMessage(logger,
                                    requestHeader,
                                    redisMessageType,
                                    messageProcessingId,
                                    translateClient,
                                    stack,
                                    timerHolder)
                            .map(message -> message.withRetrialConfiguration(retrialConfig));
                        }
                );
    }



    /**
     * Update the child list for the parent of a request message.
     *
     * @param logger          context logger
     * @param requestMessage  request message being sent
     * @param mpfs3Helper     mpf s3 helper
     * @param outboundMessage outbound message to save in the history stack
     * @return Single of the request message.
     */
    public static Single<Message> updateChildListForRequestMessage(ContextLogger logger,
                                                                   Message requestMessage,
                                                                   MPFS3Helper mpfs3Helper,
                                                                   Message outboundMessage) {
        if (requestMessage.getStack().isEmpty()) {
            return Single.just(outboundMessage);
        }
        MessageStackEntry parentMessageStackEntry = requestMessage.getStack().get(requestMessage.getStack().size() - 1);
        return mpfs3Helper.getAndDecodeS3File(parentMessageStackEntry, true, logger)
                .flatMap(parentMessage -> {
                    parentMessage.getS3Details().getChildList()
                            .add(MessageChildListEntry.convertToChildListEntry(requestMessage));

                    if (outboundMessage.getPayloadSchemaName().startsWith(
                            FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX)) {
                        parentMessage.getS3Details().getHistory()
                                .add(MessageHistoryEntry.convertToHistoryEntry(
                                        MessageChildListEntry.convertToChildListEntry(outboundMessage)));
                    }
                    logger.debug("Writing children to s3MessageKey: {}", parentMessage.getS3MessageKey());
                    return mpfs3Helper.saveMPFMessageToS3(parentMessage,
                            MessageKeyUtils.determineS3MessageKey(parentMessage));
                }).flatMap(ign -> Single.just(outboundMessage));
    }

    /**
     * Get the message stack for a request message getting sent after processing the given message.
     *
     * @param processedIntermediateMessage Processed message that is sending the request message to get the stack for.
     * @return Single of the message stack for a new request message sent from the given processed message.
     */
    public static Single<List<MessageStackEntry>> getUpdatedStackForRequestMessage(
            MPFIntermediateMessageV2 processedIntermediateMessage) {
        return getDestinationTLRegionForProcessedMessage(processedIntermediateMessage.getMessage(),
                processedIntermediateMessage.getContextLogger())
                .map(processedMessageDestinationTLRegion -> {
                    Message processedMessage = processedIntermediateMessage.getMessage();
                    List<MessageStackEntry> stack = processedMessage.getStack().stream().map(MessageStackEntry::copy)
                            .collect(Collectors.toList());
                    if (!(!stack.isEmpty() && (RequestMessageUtils.isResponseOrErrorMessageClass(
                                    processedMessage.getMessageClass())))) {
                        addMessageStackEntry(processedIntermediateMessage, processedMessage, stack,
                                processedMessageDestinationTLRegion.orElse(null));
                    } else {
                        // If receiving a response, the caller is in the stack but should update its message type
                        // and originatingTLRegion if not already populated
                        Optional<String> originatingTLRegion =
                                Optional.ofNullable(stack.get(stack.size() - 1).getOriginatingTLRegion());
                        stack.add(stack.remove(stack.size() - 1)
                                .withMessageType(processedMessage.getMessageType())
                                .withOriginatingTLRegion(originatingTLRegion
                                        .orElse(processedMessageDestinationTLRegion.orElse(null))));
                    }
                    return stack;
                });
    }

    /**
     * Add entry to stack based on the processed message.
     *
     * @param mpfIntermediateMessage              Intermediate
     * @param processedMessage                    Message that was processed
     * @param stack                               Stack
     * @param processedMessageDestinationTLRegion destination TL region of message that was processed.
     */
    private static void addMessageStackEntry(MPFIntermediateMessageV2 mpfIntermediateMessage, Message processedMessage,
                                             List<MessageStackEntry> stack,
                                             String processedMessageDestinationTLRegion) {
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
                .withS3MessageKey(MessageKeyUtils.determineS3MessageKey(processedMessage))
                .withOriginatingApplication(mpfIntermediateMessage.getUpdatedHeader().getContext()
                        .getAppName())
                .withOriginatingTLRegion(processedMessageDestinationTLRegion));
    }

    /**
     * Get the destination TL region for a message that has been processed by the current region
     *
     * @param processedMessage Message that was processed in the current region
     * @param contextLogger    logger
     * @return Single optional of the region where the given message was processed
     */
    private static Single<Optional<String>> getDestinationTLRegionForProcessedMessage(Message processedMessage,
                                                                                      ContextLogger contextLogger) {
        return Single.fromCallable(() -> Optional.ofNullable(processedMessage.getDestinationTLRegion()))
                .flatMap(destinationRegionOptional -> destinationRegionOptional.isPresent()
                        ? Single.just(destinationRegionOptional)
                        : MultiRegionMessageUtils.getCurrentTLRegion(contextLogger));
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
                translateClient, new ArrayList<>(), new MessageOptions(), null, false,
                header.getContext().getEventId());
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
                translateClient, new ArrayList<>(), messageOptions, null, false,
                header.getContext().getEventId());
    }

    /**
     * The method to create a Message instance for send request message
     *
     * @param logger              - contextLogger to log errors
     * @param messageType         - message type
     * @param messageService      - message service
     * @param payload             - payload
     * @param header              - Headers for the message being created
     * @param translateClient     - translateClient
     * @param stack               - message stack to persist
     * @param messageOptions      - Message config options
     * @param transactionObjectId - Transaction object S3 keyRelative
     * @param isSendNoResponse    - true if the request is decoupled and will not send a response. False otherwise.
     * @param parentProcessingId  - the parent processing ID
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createRequestMessage(ContextLogger logger, String messageType, String messageService,
                                                       TLObject payload, HeadersInternalRequestHeaderV2 header,
                                                       Optional<TranslateClient> translateClient,
                                                       List<MessageStackEntry> stack,
                                                       MessageOptions messageOptions, String transactionObjectId,
                                                       boolean isSendNoResponse, String parentProcessingId) {
        return validateMessageOptionsAndGetRegion(logger, header, messageOptions)
                .flatMap(currentRegionOptional -> {
                    String currentRegion = currentRegionOptional.orElse(null);
                    return MessageUtils.getMessageType(messageType)
                            .flatMap(redisMessageType -> {
                                String guid = Guid.type1();
                                String messageProcessingId = generateRequestId(messageService, guid);
                                return createRequestMessage(logger, messageType, messageService, payload, header,
                                        translateClient, stack, messageOptions, transactionObjectId, redisMessageType,
                                        messageProcessingId, currentRegion, isSendNoResponse, parentProcessingId);
                            });
                });
    }

    /**
     * Create a request message.
     *
     * @param logger              - contextLogger to log errors
     * @param header              - Headers for the message being created
     * @param translateClient     - translateClient
     * @param stack               - message stack to persist
     * @param messageOptions      - Message config options
     * @param transactionObjectId - Transaction info
     * @param redisMessageType    - Redis info for message type
     * @param messageProcessingId - message processing ID to create request with
     * @param currentRegion       - current region
     * @param isSendNoResponse    - true if the request is decoupled and will not send a response. False otherwise.
     * @param parentProcessingId  - the parent processing ID
     * @return Request Message
     */
    private static Single<Message> createRequestMessage(ContextLogger logger, String messageType, String messageService,
                                                        TLObject payload, HeadersInternalRequestHeaderV2 header,
                                                        Optional<TranslateClient> translateClient,
                                                        List<MessageStackEntry> stack, MessageOptions messageOptions,
                                                        String transactionObjectId,
                                                        ActionFetchMessageTypeMessageTypeTypeDef redisMessageType,
                                                        String messageProcessingId, String currentRegion,
                                                        boolean isSendNoResponse, String parentProcessingId) {

        MPFMessageClass messageClass = null != redisMessageType.getMessageClass()
                ? MPFMessageClass.valueOf(redisMessageType.getMessageClass().name())
                : null;
        return checkTransactionDetails(transactionObjectId, payload, messageClass)
                .map(payloadToSend -> {
                    Message message = MessageUtils.createMessage(logger, messageType, messageService, payloadToSend,
                                    header, redisMessageType, messageProcessingId,
                                    MultiRegionMessageUtils.getDestinationTLRegion(messageOptions)
                                            .orElse(currentRegion), currentRegion,
                                    messageOptions, translateClient, stack,
                                    transactionObjectId, parentProcessingId)
                            .withRetrialConfiguration(messageOptions.getRetrialConfiguration())
                            .withSendNoResponse(isSendNoResponse);
                    if (isSendNoResponse) {
                        message.getContext().getHeaders().setLicensePlate(trimLicensePlate(logger,
                                header.getLicensePlate()));
                        message.getContext().getHeaders().setStack(trimStack(logger, header.getStack()));
                    }
                    return message;
                });
    }

    /**
     * If the MPF Request is a TRANSACTION_REQUEST, make sure they're publishing something valid.
     *
     * @param transactionObjectId keyRelative of a potential transaction object in S3
     * @param payload payload data
     * @param messageClass Class of message type
     * @return updated payload object
     */
    private static Single<TLObject> checkTransactionDetails(
            String transactionObjectId, TLObject payload, MPFMessageClass messageClass) {
        Single<TLObject> payloadToUpdate = Single.just(payload);
        //TODO TL-30220 Retrieve physical existing object and compare those attributes instead of request attributes.
        // This only needs to be validated on unpause so for 24.6 we'll just check the request sent.
        if (StringUtils.isEmpty(transactionObjectId) && Objects.nonNull(messageClass)
                && MPFMessageClass.TRANSACTION_REQUEST.equals(messageClass)) {
            payloadToUpdate = TLJsonObject.tlMapFrom(payload).toSingle()
                    .flatMap(transaction -> {
                        TLJsonObject details = transaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
                        if (Objects.isNull(details) || StringUtils.isEmpty(transaction.getString(JsonAttributes.ID))) {
                            details = new TLJsonObject();
                            details.put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.SUBMITTED.value());
                            transaction.put(JsonAttributes.TRANSACTION_DETAILS, details);
                        } else if (!StringUtils.equals(TransactionProcessStatus.SUBMITTED.value(),
                                details.getString(JsonAttributes.PROCESS_STATUS))) {
                            return Single.error(new BadRequestException(
                                    "Cannot send a transaction request that is not SUBMITTED processStatus"));
                        }
                        return Single.just(transaction);
                    });
        }
        return payloadToUpdate;
    }

    /**
     * The method to create a Message instance for send request message using an existing messageProcessingId.
     *
     * @param logger              - contextLogger to log errors
     * @param requestMessage      - request message to create
     * @param header              - Headers for the message being created
     * @param translateClient     - translateClient
     * @param stack               - message stack to persist
     * @param transactionObjectId - transaction info
     * @param messageProcessingId - mpf id
     * @param parentProcessingId  - parentProcessingId
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createRequestMessageWithId(ContextLogger logger, TLRequestMessageV2 requestMessage,
                                                             HeadersInternalRequestHeaderV2 header,
                                                             Optional<TranslateClient> translateClient,
                                                             List<MessageStackEntry> stack,
                                                             String transactionObjectId,
                                                             String messageProcessingId,
                                                             String parentProcessingId) {
        return validateMessageOptionsAndGetRegion(logger, header, requestMessage.getMessageOptions())
                .flatMap(currentRegionOptional -> {
                    String currentRegion = currentRegionOptional.orElse(null);
                    return MessageUtils.getMessageType(requestMessage.getMessageType())
                            .flatMap(redisMessageType -> createRequestMessage(logger, requestMessage.getMessageType(),
                                    requestMessage.getMessageService(), requestMessage.getPayload(),
                                    header, translateClient, stack, requestMessage.getMessageOptions(),
                                    transactionObjectId, redisMessageType, messageProcessingId, currentRegion,
                                    requestMessage.isSendNoResponse(), parentProcessingId));
                });
    }

    /**
     * Validate message options and get the current region
     *
     * @param logger            - Context logger
     * @param header            - Headers for the message being created
     * @param messageOptions    - Message config options
     * @return Single of optional string region
     */
    private static Single<Optional<String>> validateMessageOptionsAndGetRegion(ContextLogger logger,
                                                                               HeadersInternalRequestHeaderV2 header,
                                                                               MessageOptions messageOptions) {
        return MultiRegionMessageUtils.getAvailableTLRegions(logger)
                .onErrorReturn(err -> List.of())
                .flatMapCompletable(availableTlRegions ->
                        Completable.fromAction(() -> {
                            validateMessageOptions(messageOptions, availableTlRegions, logger);
                            populateRetrialDefaultsIfNeeded(messageOptions);
                            updateProcessNetworkIdIfNeeded(header, messageOptions);
                            updateBusinessObjectIfNeeded(header, messageOptions);
                        })).andThen(Single.defer(() ->
                        MultiRegionMessageUtils.getCurrentTLRegion(logger)));
    }

    /**
     * The method to create a Multi-Region Message instance for send request message
     *
     * @param message                - Request/response message to send cross-region
     * @param outboundMessagePayload - Outbound message payload containing message to send cross-region
     * @param logger                 - contextLogger to log errors
     * @param translateClient        - translateClient
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createOutboundMpfRequestMessage(Message message,
                                                                  ForwardingOutboundMpfMessageV1 outboundMessagePayload,
                                                                  ContextLogger logger,
                                                                  Optional<TranslateClient> translateClient) {
        return createRequestMessage(logger,
                FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE,
                outboundMessagePayload, message.getContext().getHeaders(), translateClient,
                message.getStack(),
                new MessageOptions()
                        .withRetrialConfiguration(message.getRetrialConfiguration()),
                message.getTransactionObjectId(), message.isSendNoResponse(), message.getParentProcessingId());
    }

    /**
     * Save the given childMessage as a history entry of the given parent message.
     *
     * @param parentMessage Parent message for the outgoing child message
     * @param childMessage  Message being sent for which to record a message history entry
     * @param mpfS3Helper   MPF S3 helper
     * @param logger        Context logger to log any errors
     * @return Completable, will log but otherwise ignore any errors
     */
    public static Completable saveMessageToHistory(Message parentMessage,
                                                   Message childMessage,
                                                   MPFS3Helper mpfS3Helper,
                                                   ContextLogger logger) {
        return Completable.fromAction(() -> parentMessage.getS3Details().getHistory().add(MessageHistoryEntry
                .convertToHistoryEntry(MessageChildListEntry.convertToChildListEntry(childMessage))))
                .andThen(Single.defer(() ->
                        mpfS3Helper.saveMPFMessageToS3(parentMessage,
                                MessageKeyUtils.determineS3MessageKey(parentMessage))))
                .ignoreElement()
                .onErrorResumeNext(err -> {
                    logger.warn("Failed to save history entry for outbound request message", err);
                    return Completable.complete();
                });
    }

    /**
     * Validate that the latest message stack entry for a multi-region request message has a non-null originating region
     *
     * @param requestMessage Message to validate
     * @return Completable once message stack is validated.
     */
    public static Completable validateRequestMessageStackOriginatingTLRegion(Message requestMessage) {
        Completable validationCompletable = Completable.complete();
        if (CollectionUtils.isNotEmpty(requestMessage.getStack())
                && StringUtils.isNotBlank(requestMessage.getDestinationTLRegion())
                && StringUtils.isBlank(MessageUtils.getLatestMessageStackEntry(requestMessage)
                .getOriginatingTLRegion())) {
            validationCompletable =
                    Completable.error(new MPFBadRequestException(INVALID_ORIGINATING_REGION_FOR_REQUEST));
        }
        return validationCompletable;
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
     * @param partitionGroupConfiguration  - Configuration for partition group to publish response message
     * @param translateClient              - translateClient
     * @param stack                        - message stack to persist. must be non-empty for a response message
     * @param messageRequestDetail         - message request details to preserve
     * @param requestS3MessageKey          - s3MessageKey of request message where response will be stored
     * @param transactionObjectId          - Workflow states for message
     * @param messageOptions               - Message options for response
     * @param retryConfig                  - retry configuration on the message
     * @param parentProcessingId           - parent processing ID
     * @param mpfs3TagFile                 - File to tag for response message
     * @return Message object for sending an MPF response
     */
    public static Single<Message> createResponseMessage(ContextLogger logger, String messageType, String messageService,
                                                        TLObject payload, String messageProcessingId,
                                                        long messageProcessingStartedTime,
                                                        HeadersInternalRequestHeaderV2 header,
                                                        PartitionGroupConfiguration partitionGroupConfiguration,
                                                        Optional<TranslateClient> translateClient,
                                                        List<MessageStackEntry> stack,
                                                        MessageRequestDetail messageRequestDetail,
                                                        String requestS3MessageKey, String transactionObjectId,
                                                        MessageOptions messageOptions,
                                                        MessageRetrialConfiguration retryConfig,
                                                        String parentProcessingId, MPFS3TagFile mpfs3TagFile) {
        return getCurrentTLRegionAndUpdateBusinessObject(logger, header, messageOptions)
                .flatMap(currentTLRegion -> MessageUtils.getMessageType(messageType)
                        .map(redisMessageType -> MessageUtils.createResponseMessage(logger, messageType, messageService,
                                payload, header, redisMessageType, messageProcessingId, messageProcessingStartedTime,
                                requestS3MessageKey,
                                getOriginatingTLRegionFromStack(stack).orElse(currentTLRegion.orElse(null)),
                                currentTLRegion.orElse(null), partitionGroupConfiguration,
                                translateClient, stack, messageRequestDetail, transactionObjectId, retryConfig,
                                parentProcessingId, mpfs3TagFile)));
    }

    /**
     * The method to create a v2 Response message from an executed timer.  Most of the fields on the timerHolder
     * will be used to construct the message.  However, the message referenced by timerHolder.messageKey will be
     * downloaded from S3 and its values will be used to set:
     * <ul>
     *     <li>messageProcessingId</li>
     *     <li>messageProcessingStartedTime</li>
     *     <li>s3Details</li>
     *     <li>originatingTLRegion</li>
     * </ul>
     *
     * @param logger           - contextLogger to log errors
     * @param header           - the header
     * @param timerHolder      - timer message holder
     * @param s3helper         - the s3 helper to fetch the original message from S3.
     * @param translateClient  - the translate client
     * @return Message object for sending an MPF response
     */
    public static Single<Message> createResponseFromTimer(ContextLogger logger,
                                                          HeadersInternalRequestHeaderV2 header,
                                                          TimerRequestHolder timerHolder,
                                                          MPFS3Helper s3helper,
                                                          Optional<TranslateClient> translateClient) {
        if (StringUtils.isBlank(timerHolder.getMessageKey())) {
            return Single.error(new MPFIllegalArgumentException("messageKey cannot be null"));
        }

        ArrayList<MessageStackEntry> stack = new Gson().fromJson(timerHolder.getStack(),
                new TypeToken<ArrayList<MessageStackEntry>>() {}.getType());
        if (stack.isEmpty()) {
            return Single.error(new MPFIllegalArgumentException("stack cannot be empty for response created from "
                    + "timer."));
        }

        MessageRetrialConfiguration retrialConfig = new MessageRetrialConfiguration()
                .withMaxRetryCount(timerHolder.getMaxRetryCount())
                .withParkBackOffInSeconds(timerHolder.getParkBackOffInSeconds());

        return s3helper.getAndDecodeS3File(timerHolder.getMessageKey(), logger)
                // Note:  originalMessage might actually reflect a request in some re-processing edge cases.
                .flatMap(originalMessage -> createResponseMessage(logger,
                        timerHolder.getMessageType(),
                        timerHolder.getMessageService(),
                        timerHolder.getPayload(),
                        originalMessage.getMessageProcessingId(),
                        originalMessage.getMessageProcessingStartedTime(),
                        MessageUtils.createTimerMessageInternalRequestHeader(header, timerHolder),
                        timerHolder.getPartitionGroupConfiguration(),
                        translateClient,
                        stack,
                        null, /* messageRequestDetail will be set from original message */
                        timerHolder.getMessageKey(),
                        //TODO TL-31138 add transaction id for timers
                        "",
                        new MessageOptions(),
                        retrialConfig,
                        timerHolder.getParentProcessingId(),
                        null)
                        // Preserve the origin of the original message in case failure happened within destination.
                        .map(message -> message.withOriginatingTLRegion(
                                originalMessage.getMessageClass().isRequest
                                        ? originalMessage.getDestinationTLRegion() /* Should be rare */
                                        : originalMessage.getOriginatingTLRegion()))
                        // Preserve the S3 details of the original message
                        .map(message -> message.withS3Details(originalMessage.getS3Details()))
                        // Set the retry count on the message
                        .map(message -> message.withCurrentRetryCount(
                                Optional.ofNullable(timerHolder.getCurrentRetryCount()).orElse(0)))
                        // Set message error preserved on timer
                        .map(message -> message.withMessageError(timerHolder.getMessageError()))

                );
    }

    /**
     * Get current TL region and update business object on headers from message options.
     *
     * @param logger         - Context logger
     * @param header         - Headers for the message being created
     * @param messageOptions - Message config options
     * @return Single of optional string region
     */
    private static Single<Optional<String>> getCurrentTLRegionAndUpdateBusinessObject(ContextLogger logger,
                                                                                       HeadersInternalRequestHeaderV2 header,
                                                                                       MessageOptions messageOptions) {
        MessageOptions messageOptionsToUse = Optional.ofNullable(messageOptions).orElse(new MessageOptions());
        return MultiRegionMessageUtils.getCurrentTLRegion(logger)
                .map(currentTLRegion -> {
                    updateBusinessObjectIfNeeded(header, messageOptionsToUse);
                    return currentTLRegion;
                });
    }


    /**
     * Check whether a messageClass is a response or error response
     *
     * @param messageClass - message class
     * @return whether is response or error response message class or not
     */
    public static boolean isResponseOrErrorMessageClass(MPFMessageClass messageClass) {
        return messageClass.isResponse || MPFMessageClass.ERROR_RESPONSE.equals(messageClass);
    }
}
