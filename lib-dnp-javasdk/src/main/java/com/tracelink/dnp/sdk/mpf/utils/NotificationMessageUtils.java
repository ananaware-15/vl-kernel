/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackInternal;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.updateProcessNetworkIdIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.validateMessageOptions;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY;

/**
 * Util class for notification message
 * Created by itopping 22Dec2021
 */
public class NotificationMessageUtils {

    /**
     * The method to create a MessageInternal instance for fact message
     *
     * @param logger                   - contextlogger to log errors
     * @param dnpMessageHeaderInternal - dnp message header
     * @param messageType              - message type
     * @param payload                  - payload
     * @param translateClient          - translateClient
     * @return a single of MessageInternal
     */
    public static Single<MessageInternal> createFactMessageInternal(ContextLogger logger,
                                                                    DNPMessageHeaderInternal dnpMessageHeaderInternal,
                                                                    String messageType, TLObject payload,
                                                                    Optional<TranslateClient> translateClient) {
        return MessageUtils.validatePublishFactRequest(messageType, payload)
                .andThen(createFactMessageInternalUnsafe(
                        dnpMessageHeaderInternal,
                        messageType,
                        MessageUtils.getPayload(logger, payload, "Notification createFactMessageInternal",
                                translateClient)));
    }


    /**
     * The method to create a MessageInternal instance for fact message. This verison accepts an arbitrary string and
     * performs no validation on it at all. This is only intended for use in special cases like the Opus jumpbox, you
     * should probably use the safe version instead.
     *
     * @param dnpMessageHeaderInternal - dnp message header
     * @param messageType              - message type
     * @param payload                  - payload
     * @return a single of MessageInternal
     */
    public static Single<MessageInternal> createFactMessageInternalUnsafe(
            DNPMessageHeaderInternal dnpMessageHeaderInternal,
            String messageType,
            String payload) {

        return Single.fromCallable(() -> messageType)
                .flatMap(NotificationMessageUtils::generateMPFHeaderForFact)
                .map(mpfHeaderInternal -> {
                    MessageInternal messageInternal = new MessageInternal();
                    messageInternal.setMpfContextInternal(generateMPFContextForFact(messageType));
                    messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
                    messageInternal.setPayload(payload);
                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    return messageInternal;
                });
    }

    private static String generateFactMessageId(String messageType, String guid) {
        return String.format("%s-%s-%s", messageType, "FACT", guid);
    }

    /**
     * Creates an MPFContextInternal for a fact.
     *
     * @param messageType   type of the fact
     * @return              context for a fact
     */
    public static MPFContextInternal generateMPFContextForFact(String messageType) {

        MPFContextInternal mpfContextInternal = new MPFContextInternal();
        mpfContextInternal.setMessageProcessingId(generateFactMessageId(messageType, Guid.type1()));
        mpfContextInternal.setMpfHistoryInternal(new MPFHistoryInternal());
        mpfContextInternal.setMpfStackInternal(new MPFStackInternal());
        return mpfContextInternal;
    }

    /**
     * Creates an MPFHeaderInternal for a fact.
     *
     * @param messageType   type of the fact
     * @return              header for a fact
     */
    public static Single<MPFHeaderInternal> generateMPFHeaderForFact(String messageType) {
        return Single.just(messageType)
                .flatMap(MessageUtils::getPayloadSchemaNameForMessageType)
                .map(payloadSchemaName -> {
                    MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
                    mpfHeaderInternal.setMessageClass(MPFMessageClass.FACT);
                    mpfHeaderInternal.setInputMessageType(messageType);
                    mpfHeaderInternal.setMessageKeyId(generateFactMessageId(messageType, Guid.type1()));
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchemaName);
                    mpfHeaderInternal.setPublishTime(getTimeNow());
                    return mpfHeaderInternal;
                });
    }

    /**
     * Function to handle Notification handler message return
     *
     * @return - TLNotificationMessageReturnSuccess or the corresponding single error if its an error return
     */
    public static Function<TLNotificationMessageReturn,
            Single<TLNotificationMessageReturnSuccess>> handleNotificationMessageReturn() {
        return notificationMessageReturn -> {
            if (notificationMessageReturn == null) {
                return Single.error(new MPFBadRequestException("TLNotificationMessageReturn is empty"));
            } else if ((notificationMessageReturn).isError()) {
                TLMessageErrorResponse errorResponse
                        = ((TLNotificationMessageReturnError) notificationMessageReturn).getErrorResponse();
                return Single.error(MPFErrorHandlingUtil
                        .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
            } else {
                return Single.fromCallable(() -> (TLNotificationMessageReturnSuccess) notificationMessageReturn);
            }
        };
    }

    /**
     * Validate Fact message
     *
     * @param messageType    - message type
     * @param payload        - payload
     * @return Completable
     */
    public static Single<ActionFetchMessageTypeMessageTypeTypeDef> validateFact(String messageType, TLObject payload) {
        if (StringUtils.isEmpty(messageType) || payload == null) {
            return Single.error(new IllegalArgumentException(MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY));
        }

        return MPFConfigRetriever.getInstance().getConfigForMessageType(messageType)
                .flatMap(existingMessageType -> (null != existingMessageType.getMessageClass()
                        && MPFMessageClass.valueOf(existingMessageType.getMessageClass().name())
                        != MPFMessageClass.FACT)
                        ? Single.error(new MPFBadRequestException("Invalid messageType for publishFact endpoint."))
                        : Single.just(existingMessageType));
    }

    /**
     * The method to create a Message instance for publish fact message
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param payload         - payload
     * @param header          - Headers for the message being created
     * @param translateClient - translateClient
     * @param useLegacyS3Key  - Indicate whether the legacy s3 key format should be used
     * @return Message object for sending a fact
     */
    public static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                    HeadersInternalRequestHeaderV2 header,
                                                    Optional<TranslateClient> translateClient,
                                                    boolean useLegacyS3Key) {
        return createFactMessage(logger, messageType, payload, header, translateClient, new MessageOptions(),
                useLegacyS3Key);
    }

    /**
     * The method to create a Message instance for publish fact message
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param payload         - payload
     * @param header          - Headers for the message being created
     * @param translateClient - translateClient
     * @param messageOptions  - MessageOptions object
     * @param useLegacyS3Key  - Indicate whether the legacy s3 key format should be used
     * @return Message object for sending a fact
     */
    public static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                    HeadersInternalRequestHeaderV2 header,
                                                    Optional<TranslateClient> translateClient,
                                                    MessageOptions messageOptions,
                                                    boolean useLegacyS3Key) {
        return MultiRegionMessageUtils.getAvailableTLRegions(logger)
                .onErrorReturn(err -> List.of())
                .flatMapCompletable(availableTLRegions ->
                        Completable.fromAction(() -> {
                            validateMessageOptions(messageOptions, availableTLRegions, logger);
                            updateProcessNetworkIdIfNeeded(header, messageOptions);
                        })).andThen(Single.defer(() ->
                        MultiRegionMessageUtils.getCurrentTLRegion(logger)))
                .flatMap(currentRegionOptional -> {
                    String currentRegion = currentRegionOptional.orElse(null);
                    return createFactMessage(logger, messageType, payload, header, translateClient,
                            currentRegion, messageOptions, useLegacyS3Key);
                });
    }

    /**
     * The method to create a Message instance for publish fact message
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param payload         - payload
     * @param header          - Headers for the message being created
     * @param translateClient - translateClient
     * @param currentRegion   - current region where fact will be sent from
     * @param messageOptions  - message options to use to send fact
     * @param useLegacyS3Key  - Indicate whether the legacy s3 key format should be used
     * @return Message object for sending a fact
     */
    private static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                     HeadersInternalRequestHeaderV2 header,
                                                     Optional<TranslateClient> translateClient,
                                                     String currentRegion, MessageOptions messageOptions,
                                                     boolean useLegacyS3Key) {
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateFactMessageId(messageType, guid);
                            return MessageUtils.createMessage(logger, messageType, null, payload, header,
                                    redisMessageType, messageProcessingId,
                                    MultiRegionMessageUtils.getDestinationTLRegion(messageOptions)
                                            .orElse(currentRegion), currentRegion,
                                    messageOptions.getPartitionGroupConfiguration(),
                                    translateClient, new ArrayList<>(), null, useLegacyS3Key);
                        }
                );
    }

    /**
     * The method to create a Multi-Region Outbound Mpf Fact Message
     *
     * @param outboundMessagePayload - Outbound message payload containing message to send cross-region
     * @param messageHeaders         - Message context headers to use for outbound message
     * @param logger                 - contextLogger to log errors
     * @param translateClient        - translateClient
     * @param useLegacyS3Key         - Indicate whether the legacy s3 key format should be used
     * @return Outbound message object for sending a multi-region fact
     */
    public static Single<Message> createOutboundMpfFactMessage(ForwardingOutboundMpfMessageV1 outboundMessagePayload,
                                                               HeadersInternalRequestHeaderV2 messageHeaders,
                                                               ContextLogger logger,
                                                               Optional<TranslateClient> translateClient,
                                                               boolean useLegacyS3Key) {
        return createFactMessage(logger, FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE, outboundMessagePayload,
                messageHeaders, translateClient, useLegacyS3Key);
    }
}
