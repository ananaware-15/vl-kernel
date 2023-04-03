/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.region.RegionUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.elasticsearch.common.collect.List;

import java.util.ArrayList;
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

    private static String generateFactMessageId(String messageType, String guid) {
        return String.format("%s-%s-%s", messageType, "FACT", guid);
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
     * Validate Fact message
     *
     * @param messageType    - message type
     * @param payload        - payload
     * @return Completable
     */
    public static Single<MessageType> validateFact(String messageType, TLObject payload) {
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
     * @return Message object for sending a fact
     */
    public static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                    HeadersInternalRequestHeaderV2 header,
                                                    Optional<TranslateClient> translateClient) {
        return createFactMessage(logger, messageType, payload, header, translateClient, new MessageOptions());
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
     * @return Message object for sending a fact
     */
    public static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                    HeadersInternalRequestHeaderV2 header,
                                                    Optional<TranslateClient> translateClient,
                                                    MessageOptions messageOptions) {
        return TLRedisClientRegistry.getProvider().getClient()
                .map(redisClient -> new RegionUtils(redisClient, logger))
                .flatMap(regionUtils -> regionUtils.getTlRegions()
                        .onErrorReturn(err -> List.of())
                        .flatMapCompletable(availableTLRegions ->
                                Completable.fromAction(() -> {
                                    validateMessageOptions(messageOptions, availableTLRegions, logger);
                                    updateProcessNetworkIdIfNeeded(header, messageOptions);
                                })).andThen(Single.defer(() ->
                                MultiRegionMessageUtils.getCurrentTLRegion(regionUtils, logger))))
                .flatMap(currentRegionOptional -> {
                    String currentRegion = currentRegionOptional.orElse(null);
                    return createFactMessage(logger, messageType, payload, header, translateClient,
                            MultiRegionMessageUtils.getDestinationTLRegion(messageOptions).orElse(currentRegion),
                            currentRegion);
                });
    }

    /**
     * The method to create a Message instance for publish fact message
     *
     * @param logger              - contextLogger to log errors
     * @param messageType         - message type
     * @param payload             - payload
     * @param header              - Headers for the message being created
     * @param translateClient     - translateClient
     * @param destinationTLRegion - destination region to send fact to
     * @param originatingTLRegion - current region where fact will be sent from
     * @return Message object for sending a fact
     */
    private static Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                                    HeadersInternalRequestHeaderV2 header,
                                                    Optional<TranslateClient> translateClient,
                                                    String destinationTLRegion, String originatingTLRegion) {
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateFactMessageId(messageType, guid);
                            return MessageUtils.createMessage(logger, messageType, null, payload, header,
                                    redisMessageType, messageProcessingId, destinationTLRegion, originatingTLRegion,
                                    translateClient, new ArrayList<>(), null);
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
     * @return Outbound message object for sending a multi-region fact
     */
    public static Single<Message> createOutboundMpfFactMessage(ForwardingOutboundMpfMessageV1 outboundMessagePayload,
                                                               HeadersInternalRequestHeaderV2 messageHeaders,
                                                               ContextLogger logger,
                                                               Optional<TranslateClient> translateClient) {
        return createFactMessage(logger, FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE, outboundMessagePayload,
                messageHeaders, translateClient);
    }
}
