/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.fasterxml.jackson.annotation.JsonValue;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.wv.common.util.Guid;

import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;

import io.reactivex.Completable;
import io.reactivex.Single;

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
                                && existingMessageType.getMessageClass() != MessageType.MessageClass.ACTIVITY_RESPONSE
                                && existingMessageType.getMessageClass() != MessageType.MessageClass.DECIDER_REQUEST)
                                ? Single.error(new MPFBadRequestException("Invalid messageType "
                                + existingMessageType.getMessageTypeFqn() + " for activity handler response."))
                                : mpfConfigRetriever.getConfigForMessageService(messageService))))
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
    public static Completable validateDeciderResponseMessage(String messageType, String messageService,
                                                             TLObject payload) {
        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return validateEmptyRequestFields(messageType, messageService, payload)
                .andThen(Single.defer(() -> mpfConfigRetriever.getConfigForMessageType(messageType)
                        .flatMap(existingMessageType -> (null != existingMessageType.getMessageClass()
                                && existingMessageType.getMessageClass() != MessageType.MessageClass.DECIDER_RESPONSE
                                && existingMessageType.getMessageClass() != MessageType.MessageClass.DECIDER_REQUEST)
                                ? Single.error(new MPFBadRequestException("Invalid messageType "
                                + existingMessageType.getMessageTypeFqn() + " for decider handler response."))
                                : mpfConfigRetriever.getConfigForMessageService(messageService))))
                .flatMapCompletable(existingMessageService -> validateRequestMessageService(existingMessageService,
                        "Message service '%s' to send decider response is not valid, "
                                + "should be decider or activity message service"));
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
     * The method to create a Message instance for send request message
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
    public static Single<Message> createRetryRequestMessage(ContextLogger logger, String messageType,
                                                            String messageService, TLObject payload,
                                                            HeadersInternalRequestHeaderV2 header,
                                                            Optional<TranslateClient> translateClient,
                                                            List<MessageStackEntry> stack,
                                                            TimerRequestHolder timerHolder) {

        MessageRetrialConfiguration retrialConfig = new MessageRetrialConfiguration()
                .withMaxRetryCount(timerHolder.getMaxRetryCount())
                .withParkBackOffInSeconds(timerHolder.getParkBackOffInSeconds());
        header.setStack(Json.decodeValue(timerHolder.getHeaderStack(),
                TypeReferences.MAP_STRING_OBJECT).orElse(new HashMap<>()));
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateRequestId(messageService, guid);
                            return MessageUtils.createRetryRequestMessage(logger, messageType,
                                            messageService, payload, header,
                                            redisMessageType, messageProcessingId, translateClient,
                                            stack, timerHolder.getCurrentRetryCount())
                                    .withS3MessageFile("s3-file-url")
                                    .withRetrialConfiguration(retrialConfig);
                        }
                );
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
                translateClient, new ArrayList<>());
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
                translateClient, new ArrayList<>(), messageOptions);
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
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createRequestMessage(ContextLogger logger, String messageType, String messageService,
                                                       TLObject payload, HeadersInternalRequestHeaderV2 header,
                                                       Optional<TranslateClient> translateClient,
                                                       List<MessageStackEntry> stack) {
        return createRequestMessage(logger, messageType, messageService, payload, header, translateClient, stack,
                new MessageOptions().withRetrialConfiguration(new MessageRetrialConfiguration()
                        .withMaxRetryCount(EnvironmentUtils.getDefaultParkMessageMaxRetryCount())
                        .withParkBackOffInSeconds(EnvironmentUtils.getDefaultParkMessageBackoffSeconds())));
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
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createRequestMessage(ContextLogger logger, String messageType, String messageService,
                                                       TLObject payload, HeadersInternalRequestHeaderV2 header,
                                                       Optional<TranslateClient> translateClient,
                                                       List<MessageStackEntry> stack,
                                                       MessageOptions messageOptions) {
        if (null == messageOptions) {
            throw new IllegalArgumentException("messageOptions cannot be null");
        }
        populateRetrialDefaultsIfNeeded(messageOptions);

        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateRequestId(messageService, guid);
                            return MessageUtils.createMessage(logger, messageType, messageService, payload, header,
                                            redisMessageType, messageProcessingId, translateClient, stack)
                                    .withS3MessageFile("s3-file-url")
                                    .withRetrialConfiguration(messageOptions.getRetrialConfiguration());
                        }
                );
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
     * @param logger                            - contextLogger to log errors
     * @param messageType                       - message type
     * @param messageService                    - message service
     * @param payload                           - payload
     * @param messageProcessingId               - Message processing id for the request message this response is for
     * @param messageProcessingStartedTime      - UTC Time that message processing started for the message to create
     * @param header                            - Headers for the message being created
     * @param translateClient                   - translateClient
     * @param stack                             - message stack to persist
     * @return Message object for sending an MPF response
     */
    public static Single<Message> createResponseMessage(ContextLogger logger, String messageType, String messageService,
                                                        TLObject payload, String messageProcessingId,
                                                        long messageProcessingStartedTime,
                                                        HeadersInternalRequestHeaderV2 header,
                                                        Optional<TranslateClient> translateClient,
                                                        List<MessageStackEntry> stack) {
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> MessageUtils.createResponseMessage(logger, messageType, messageService,
                                payload, header, redisMessageType, messageProcessingId, messageProcessingStartedTime,
                                translateClient, stack)
                        .withS3MessageFile("s3-file-url"));
    }

    /**
     * Creates a decider request message from the return of a TLErrorMessageHandlerRxV2 handler. Could be the default
     * or a custom error handler.
     *
     * @param logger ContextLogger
     * @param messageType Message Type to be sent
     * @param messageService Message Service to send to
     * @param payload Payload to be sent
     * @param messageV2 Error Message that triggered the handler
     * @param translateClient Translate client
     * @param stack Message Stack
     * @param pauseDuration Duration to pause message for in seconds
     * @return Single Message
     */
    public static Single<Message> createErrorDeciderRequestMessage(ContextLogger logger, String messageType,
                                                                   String messageService,
                                                                   TLObject payload, MPFIntermediateMessageV2 messageV2,
                                                                   Optional<TranslateClient> translateClient,
                                                                   List<MessageStackEntry> stack, long pauseDuration) {

        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                    String messageProcessingId = generateRequestId(messageService, Guid.type1());
                    return (Message) MessageUtils.createMessage(logger, messageType, messageService, payload,
                                    messageV2.getUpdatedHeader(), redisMessageType, messageProcessingId,
                                    translateClient, stack)
                            .withRetrialConfiguration(messageV2.getMessage().getRetrialConfiguration())
                            .withCurrentRetryCount(messageV2.getMessage().getCurrentRetryCount())
                            .withMessageDelay(pauseDuration)
                            .withS3MessageFile("s3-file-url")
                            .withPaused(pauseDuration > 0)
                            .withStepName(messageV2.getMessage().getStepName())
                            .withContextVariables(messageV2.getMessage().getContextVariables());
                });
    }

}
