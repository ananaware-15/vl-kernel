/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.wv.common.util.Guid;

import org.apache.commons.lang3.StringUtils;

import io.reactivex.Completable;
import io.reactivex.CompletableSource;
import io.reactivex.Single;

import java.util.Optional;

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
        validateEmptyRequestFields(messageType, messageService, payload);

        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return mpfConfigRetriever.getConfigForMessageType(messageType)
                .flatMap(existingMessageType ->
                        (null != existingMessageType.getMessageClass() && !MPFMessageClass.valueOf(
                                existingMessageType.getMessageClass().name()).isRequest)
                                ? Single.error(new MPFBadRequestException("Invalid messageType "
                                + existingMessageType.getMessageTypeFqn() + " for sending request."))
                                : mpfConfigRetriever.getConfigForMessageService(messageService))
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
        validateEmptyRequestFields(messageType, messageService, payload);

        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return mpfConfigRetriever.getConfigForMessageType(messageType)
                .flatMap(existingMessageType ->
                        (null != existingMessageType.getMessageClass()
                                && existingMessageType.getMessageClass() != MessageType.MessageClass.ACTIVITY_RESPONSE
                                && existingMessageType.getMessageClass() != MessageType.MessageClass.DECIDER_REQUEST)
                                ? Single.error(new MPFBadRequestException("Invalid messageType "
                                + existingMessageType.getMessageTypeFqn() + " for activity handler response."))
                                : mpfConfigRetriever.getConfigForMessageService(messageService))
                .flatMapCompletable(existingMessageService -> validateRequestMessageService(existingMessageService,
                        "Message service '%s' to send activity response is not valid, "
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
    public static Single<Boolean> validateDeciderResponseMessage(String messageType, String messageService,
                                                             TLObject payload) {
        checkIfAnyEmptyFields(messageType, messageService, payload);

        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return checkIfAnyEmptyFields(messageType, messageService, payload)
                ? Single.just(false)
                : mpfConfigRetriever.getConfigForMessageType(messageType)
                .flatMap(existingMessageType ->
                        (null != existingMessageType.getMessageClass()
                                && existingMessageType.getMessageClass() != MessageType.MessageClass.DECIDER_RESPONSE
                                && existingMessageType.getMessageClass() != MessageType.MessageClass.DECIDER_REQUEST)
                                ? Single.error(new MPFBadRequestException("Invalid messageType "
                                + existingMessageType.getMessageTypeFqn() + " for decider handler response."))
                                : mpfConfigRetriever.getConfigForMessageService(messageService))
                .flatMapCompletable(existingMessageService -> validateRequestMessageService(existingMessageService,
                        "Message service '%s' to send decider response is not valid, "
                                + "should be decider or activity message service"))
                .toSingleDefault(true);
    }

    /**
     * Checks if any fields for a request are empty
     *
     * @param messageType    Message type
     * @param messageService Message service
     * @param payload        Payload
     */
    private static boolean checkIfAnyEmptyFields(String messageType, String messageService, TLObject payload) {
        return StringUtils.isEmpty(messageType) || StringUtils.isEmpty(messageService) || payload == null;
    }

    /**
     * Validates that the basic fields for a request message aren't empty.
     *
     * @param messageType    Message type
     * @param messageService Message service
     * @param payload        Payload
     */
    private static void validateEmptyRequestFields(String messageType, String messageService, TLObject payload) {
        if (StringUtils.isEmpty(messageType)) {
            throw new IllegalArgumentException("messageType on outgoing request is empty");
        } else if (StringUtils.isEmpty(messageService)) {
            throw new IllegalArgumentException("messageService on outgoing request is empty");
        } else if (payload == null) {
            throw new IllegalArgumentException("payload on outgoing request is empty");
        }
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
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateRequestId(messageService, guid);
                            return MessageUtils.createMessage(logger, messageType, messageService, payload, header,
                                            redisMessageType, guid, messageProcessingId, translateClient)
                                    .withS3MessageFile("s3-file-url");
                        }
                );
    }
}
