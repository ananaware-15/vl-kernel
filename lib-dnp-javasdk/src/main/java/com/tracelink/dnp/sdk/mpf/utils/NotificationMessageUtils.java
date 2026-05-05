/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev5.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.wv.utils.common.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.populateRetrialDefaultsIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.updateBusinessObjectIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.updateProcessNetworkIdIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.validateAndCreateRetrialConfiguration;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.validateMessageOptions;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY;

/**
 * Util class for notification message
 * Created by itopping 22Dec2021
 */
public class NotificationMessageUtils {

    private static String generateFactMessageId(String messageType, String guid) {
        return String.format("%s-%s-%s", messageType, "FACT", guid);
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
            return Single.error(new MPFIllegalArgumentException(MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY));
        }

        return MPFConfigRetriever.getInstance().getConfigForMessageType(messageType)
                .flatMap(existingMessageType -> (null != existingMessageType.getMessageClass()
                        && MPFMessageClass.valueOf(existingMessageType.getMessageClass().name())
                        != MPFMessageClass.FACT)
                        ? Single.error(new MPFBadRequestException("Invalid messageType for publishFact endpoint."))
                        : Single.just(existingMessageType));
    }


    /**
     * The method to create a Message instance for publish fact message from executed timer
     *
     * @param logger        - context logger for logging
     * @param header        - HeadersInternalRequestHeaderV2
     * @param factHolder    - timerFactHolder with header values
     * @return Message object for sending a fact
     */
    public static Single<Message> createFactMessageFromTimer(ContextLogger logger,
                                                             HeadersInternalRequestHeaderV2 header,
                                                             TimerFactHolder factHolder) {
        String messageProcessingId;
        if (StringUtils.isBlank(factHolder.getMessageKey())) {
            messageProcessingId = generateFactMessageId(factHolder.getMessageType(), Guid.type1());
        } else {
            String[] keySplit = factHolder.getMessageKey().split("/");
            messageProcessingId = keySplit[keySplit.length - 1];
        }
        return createFactMessage(logger,
                factHolder.getMessageType(),
                factHolder.getPayload(),
                MessageUtils.createTimerMessageInternalRequestHeader(header, factHolder),
                Optional.empty(),
                new AdminMessageOptions()
                        .withDestinationRegion(factHolder.getDestinationRegion())
                        .withRetrialConfiguration(validateAndCreateRetrialConfiguration(
                                factHolder.getParkBackOffInSeconds(),
                                factHolder.getMaxRetryCount()
                        ))
                        .withPartitionGroupConfiguration(factHolder.getPartitionGroupConfiguration()),
                factHolder.getParentProcessingId(),
                messageProcessingId);
    }

    /**
     * The method to create a Message instance for publish fact message
     *
     * @param logger                - contextLogger to log errors
     * @param messageType           - message type
     * @param payload               - payload
     * @param header                - Headers for the message being created
     * @param translateClient       - translateClient
     * @param retrialConfig         - retry config on the message
     * @param parentProcessingID    - the parent processing ID
     * @return Message object for sending a fact
     */
    public static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                    HeadersInternalRequestHeaderV2 header,
                                                    Optional<TranslateClient> translateClient,
                                                    MessageRetrialConfiguration retrialConfig,
                                                    String parentProcessingID) {
        return createFactMessage(logger, messageType, payload, header, translateClient,
                new MessageOptions().withRetrialConfiguration(retrialConfig), parentProcessingID);
    }

    /**
     * The method to create a Message instance for publish fact message
     *
     * @param logger                - contextLogger to log errors
     * @param messageType           - message type
     * @param payload               - payload
     * @param header                - Headers for the message being created
     * @param translateClient       - translateClient
     * @param messageOptions        - MessageOptions object
     * @param parentProcessingId    - parent processing id
     * @return Message object for sending a fact
     */
    public static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                    HeadersInternalRequestHeaderV2 header,
                                                    Optional<TranslateClient> translateClient,
                                                    MessageOptions messageOptions, String parentProcessingId) {
        return createFactMessage(logger, messageType, payload, header, translateClient, messageOptions,
                parentProcessingId, generateFactMessageId(messageType, Guid.type1()));
    }

    /**
     * The method to create a Message instance for publish fact message
     *
     * @param logger                - contextLogger to log errors
     * @param messageType           - message type
     * @param payload               - payload
     * @param header                - Headers for the message being created
     * @param translateClient       - translateClient
     * @param messageOptions        - MessageOptions object
     * @param parentProcessingId    - parent processing id
     * @param messageProcessingId   - message processing id
     * @return Message object for sending a fact
     */
    public static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                    HeadersInternalRequestHeaderV2 header,
                                                    Optional<TranslateClient> translateClient,
                                                    MessageOptions messageOptions, String parentProcessingId,
                                                    String messageProcessingId) {
        return MultiRegionMessageUtils.getAvailableTLRegions(logger)
                .onErrorReturn(err -> List.of())
                .flatMapCompletable(availableTLRegions ->
                        Completable.fromAction(() -> {
                            validateMessageOptions(messageOptions, availableTLRegions, logger);
                            populateRetrialDefaultsIfNeeded(messageOptions);
                            updateProcessNetworkIdIfNeeded(header, messageOptions);
                            updateBusinessObjectIfNeeded(header, messageOptions);
                        })).andThen(Single.defer(() ->
                        MultiRegionMessageUtils.getCurrentTLRegion(logger)))
                .flatMap(currentRegionOptional -> {
                    String currentRegion = currentRegionOptional.orElse(null);
                    return createFactMessage(logger, messageType, payload, header, translateClient,
                            currentRegion, messageOptions, parentProcessingId, messageProcessingId);
                });
    }

    /**
     * The method to create a Message instance for publish fact message
     *
     * @param logger                - contextLogger to log errors
     * @param messageType           - message type
     * @param payload               - payload
     * @param header                - Headers for the message being created
     * @param translateClient       - translateClient
     * @param currentRegion         - current region where fact will be sent from
     * @param messageOptions        - message options to use to send fact
     * @param parentProcessingId    - the parent processingId
     * @param messageProcessingId   - message processing id
     * @return Message object for sending a fact
     */
    private static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                     HeadersInternalRequestHeaderV2 header,
                                                     Optional<TranslateClient> translateClient,
                                                     String currentRegion, MessageOptions messageOptions,
                                                     String parentProcessingId, String messageProcessingId) {
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> MessageUtils.createMessage(logger, messageType, null, payload, header,
                                            redisMessageType, messageProcessingId,
                                            MultiRegionMessageUtils.getDestinationTLRegion(messageOptions)
                                                    .orElse(currentRegion), currentRegion,
                                            messageOptions, translateClient,
                                            new ArrayList<>(), null, parentProcessingId)
                                    .withRetrialConfiguration(messageOptions.getRetrialConfiguration())
                                    .withBypassS3(Boolean.TRUE.equals(redisMessageType.getBypassS3()))
                );
    }

    /**
     * The method to create a Multi-Region Outbound Mpf Fact Message
     *
     * @param outboundMessagePayload - Outbound message payload containing message to send cross-region
     * @param messageHeaders         - Message context headers to use for outbound message
     * @param logger                 - contextLogger to log errors
     * @param translateClient        - translateClient
     * @param retrialConfig          - retrial config on the message
     * @param parentProcessingId     - the parent processing ID
     * @return Outbound message object for sending a multi-region fact
     */
    public static Single<Message> createOutboundMpfFactMessage(ForwardingOutboundMpfMessageV1 outboundMessagePayload,
                                                               HeadersInternalRequestHeaderV2 messageHeaders,
                                                               ContextLogger logger,
                                                               Optional<TranslateClient> translateClient,
                                                               MessageRetrialConfiguration retrialConfig,
                                                               String parentProcessingId) {
        return createFactMessage(logger, FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE, outboundMessagePayload,
                messageHeaders, translateClient, retrialConfig, parentProcessingId);
    }
}
