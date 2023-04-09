/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.region.RegionUtils;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.util.AwsUtils;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.KAFKA_STORAGE_PAYLOAD_SIZE_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.updateMessagePayloadForOutgoingMessage;

/**
 * Util class for multi-region messages
 * Created by jpowell 24Mar2023
 */
public class MultiRegionMessageUtils {

    public static final String FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX = "forwarding:outboundMpfMessage:";
    public static final String FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_FQN = "forwarding:outboundMpfMessage:v1.json";

    /**
     * Gets the originatingTLRegion from the message stack to use as the destination region for a response message.
     *
     * @param stack Message stack to get originating TL region from.
     * @return Optional of the originatingTLRegion of the last message stack entry.
     */
    public static Optional<String> getOriginatingTLRegionFromStack(List<MessageStackEntry> stack) {
        return stack.isEmpty()
                ? Optional.empty()
                : Optional.ofNullable(stack.get(stack.size() - 1).getOriginatingTLRegion());
    }

    /**
     * Get current TL region based on the aws region saved in environment variables
     *
     * @param contextLogger context logger
     * @return Single of the TL region corresponding to the aws region found in the environment variables.
     */
    public static Single<Optional<String>> getCurrentTLRegion(ContextLogger contextLogger) {
        return TLRedisClientRegistry.getProvider().getClient()
                .map(redisClient -> new RegionUtils(redisClient, contextLogger))
                .flatMap(regionUtils -> MultiRegionMessageUtils.getCurrentTLRegion(regionUtils, contextLogger))
                .doOnError(err -> contextLogger.warn("Failed to get current TL region, defaulting to null", err))
                .onErrorReturn(err -> Optional.empty());
    }

    /**
     * Get current TL region based on the aws region saved in environment variables
     *
     * @param regionUtils   Region utils to get tl region from aws region
     * @param contextLogger Context logger
     * @return Single of the TL region corresponding to the aws region found in the environment variables.
     */
    public static Single<Optional<String>> getCurrentTLRegion(RegionUtils regionUtils, ContextLogger contextLogger) {
        return regionUtils.getTlRegion(AwsUtils.loadRegion().id())
                .map(Optional::ofNullable)
                .doOnError(err -> contextLogger.warn("Failed to get current TL region, defaulting to null", err))
                .onErrorReturn(err -> Optional.empty());
    }

    /**
     * If admin message options are used, get the destination region, otherwise return an empty optional.
     *
     * @param messageOptions Message options to get specified destination region.
     * @return Optional destination region if specified on admin message options
     */
    public static Optional<String> getDestinationTLRegion(MessageOptions messageOptions) {
        return messageOptions instanceof AdminMessageOptions
                ? Optional.ofNullable(((AdminMessageOptions) messageOptions).getDestinationRegion())
                : Optional.empty();
    }

    /**
     * Determine if the given outgoing message will be sent cross-region.
     *
     * @param outgoingMessage Outgoing message
     * @return True if message will be sent as a multi-region message. False if message will be sent to current region
     */
    public static boolean isOutgoingMessageMultiRegion(Message outgoingMessage) {
        return StringUtils.isNotBlank(outgoingMessage.getDestinationTLRegion())
                && !outgoingMessage.getDestinationTLRegion().equals(outgoingMessage.getOriginatingTLRegion());
    }

    /**
     * Determines if the given message is a forwarding outbound message based on the payload schema.
     *
     * @param message Message to check if it is a forwarding outbound message.
     * @return True if message uses a forwarding outbound payload schema, false otherwise.
     */
    public static boolean isForwardingOutboundMessage(Message message) {
        return message.getPayloadSchemaName().startsWith(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX);
    }

    /**
     * If given message has a forwarding outbound payload, get the message that it wraps.
     *
     * @param message     Message to unwrap
     * @param mpfs3Client MPF S3 client
     * @param logger      Context logger
     * @return Message if not outbound or the message that it wraps if it is a forwarding outbound message.
     */
    public static Single<Message> unwrapMessageIfOutbound(Message message, MPFS3Client mpfs3Client,
                                                          ContextLogger logger) {
        return Single.fromCallable(() -> isForwardingOutboundMessage(message))
                .flatMap(isOutboundMessage -> isOutboundMessage
                        ? Json.IMPL.decodeValueRelaxed(message.getPayload(), ForwardingOutboundMpfMessageV1.class)
                        .toSingle()
                        .flatMap(outboundPayload ->
                                StringUtils.isBlank(outboundPayload.getData().getPresignedS3MessageFile())
                                        ? Single.just(outboundPayload.getData().getAppS3Message())
                                        : MPFS3Helper.getMPFMessageFromS3Transfer(
                                        outboundPayload.getData().getPresignedS3MessageFile(), mpfs3Client,
                                        logger))
                        .flatMap(messageString -> Json.IMPL.decodeValueRelaxed(messageString, Message.class).toSingle())
                        : Single.just(message));
    }

    /**
     * If given message has a forwarding outbound payload, get the message that it wraps.
     *
     * @param message     Message to unwrap
     * @param mpfs3Client MPF S3 client
     * @param logger      Context logger
     * @return Message if not outbound or the message that it wraps if it is a forwarding outbound message.
     */
    public static Single<Message> unwrapMessageIfOutbound(Message message, TLContext context, MPFS3Helper mpfS3Helper,
                                                          MPFS3Client mpfs3Client, ContextLogger logger) {
        return Single.fromCallable(() -> isForwardingOutboundMessage(message))
                .flatMap(isOutboundMessage -> isOutboundMessage
                ? Json.IMPL.decodeValueRelaxed(message.getPayload(), ForwardingOutboundMpfMessageV1.class)
                        .toSingle()
                        .flatMap(outboundPayload ->
                                StringUtils.isBlank(outboundPayload.getData().getPresignedS3MessageFile())
                                        ? Single.just(outboundPayload.getData().getAppS3Message())
                                        : MPFS3Helper.getMPFMessageFromS3Transfer(
                                                outboundPayload.getData().getPresignedS3MessageFile(), mpfs3Client,
                                        logger))
                        .flatMap(messageString -> Json.IMPL.decodeValueRelaxed(messageString, Message.class).toSingle())
                        .flatMap(unwrappedMessage -> Objects.isNull(context)
                                ? Single.just(unwrappedMessage)
                                : updateMessagePayloadForOutgoingMessage(unwrappedMessage, context, mpfS3Helper,
                                mpfs3Client))
                : Single.just(message));
    }

    /**
     * Create a forwarding outbound payload that references multi-region message using presignedS3MessageFile
     *
     * @param presignedS3MessageFile Message file URI of message being sent cross-region using this payload.
     * @param destinationTLRegion    Destination region for cross-region message.
     * @return Forwarding outbound mpf message payload with destinationTLRegion and presignedS3MessageFile populated.
     */
    public static ForwardingOutboundMpfMessageV1 createOutboundPayloadWithMessageFile(String presignedS3MessageFile,
                                                                                      String destinationTLRegion) {
        return new ForwardingOutboundMpfMessageV1().withData(new Data()
                .withPresignedS3MessageFile(presignedS3MessageFile)
                .withDestinationTLRegion(destinationTLRegion));
    }

    /**
     * Create a forwarding outbound payload that contains multi-region message using appS3Message
     *
     * @param encodedMessage      Encoded message file of message being sent cross-region using this payload.
     * @param destinationTLRegion Destination region for cross-region message.
     * @return Forwarding outbound mpf message payload with destinationTLRegion and appS3Message populated.
     */
    public static ForwardingOutboundMpfMessageV1 createOutboundPayloadWithEncodedMessage(String encodedMessage,
                                                                                         String destinationTLRegion) {
        return new ForwardingOutboundMpfMessageV1().withData(new Data()
                .withAppS3Message(encodedMessage)
                .withDestinationTLRegion(destinationTLRegion));
    }


    /**
     * Create forwarding outbound message for the given multi-region message
     *
     * @param multiRegionMessage Outgoing message being sent cross-region
     * @param moduleContext      Module context
     * @param logger             Logger to create message with
     * @param translateClient    Translate client to create message with
     * @param mpfS3Helper        MPF s3 helper
     * @param mpfS3Client        MPF s3 client
     * @return Forwarding outbound message wrapping the given multi-region message
     */
    public static Single<Message> createOutboundMessage(Message multiRegionMessage,
                                                         ModuleContext moduleContext,
                                                         ContextLogger logger,
                                                         Optional<TranslateClient> translateClient,
                                                         MPFS3Helper mpfS3Helper,
                                                         MPFS3Client mpfS3Client) {
        return saveMessageAndCreateOutboundPayload(multiRegionMessage, moduleContext, mpfS3Helper, mpfS3Client)
                .flatMap(outboundMessagePayload -> multiRegionMessage.getMessageClass() == MPFMessageClass.FACT
                        ? NotificationMessageUtils.createOutboundMpfFactMessage(outboundMessagePayload,
                        multiRegionMessage.getContext().getHeaders(), logger, translateClient)
                        : RequestMessageUtils.createOutboundMpfRequestMessage(multiRegionMessage,
                        outboundMessagePayload, logger, translateClient))
                .map(outboundMessage ->
                        setMessageTLRegionsIfNeeded(outboundMessage, multiRegionMessage.getOriginatingTLRegion()));
    }

    /**
     * Save the multi-region message to s3 and create the outbound message payload for that message.
     * If message size is smaller than kafkaStoragePayloadSize will save to static s3 bucket and use appS3Message
     * If message size is larger than kafkaStoragePayloadSize will save to static and transfer s3 buckets and use URI.
     *
     * @param multiRegionMessage Multi-region message to save
     * @param moduleContext      Module context
     * @param mpfS3Helper        MPF s3 helper
     * @param mpfS3Client        MPF s3 client
     * @return Forwarding outbound message payload containing either the message itself or the URI for its message file
     */
    private static  Single<ForwardingOutboundMpfMessageV1> saveMessageAndCreateOutboundPayload(
            Message multiRegionMessage, ModuleContext moduleContext, MPFS3Helper mpfS3Helper, MPFS3Client mpfS3Client) {
        return mpfS3Helper.saveMPFMessageToS3(multiRegionMessage, multiRegionMessage.determineS3MessageKey(),
                        mpfS3Client)
                .flatMap(ign -> Json.encode(multiRegionMessage).toSingle())
                // TODO TL-1282 Access kafkaStoragePayloadSize from deployment mpf config instead of app config
                .flatMap(encodedMessage -> encodedMessage.length() < MapUtils.getInteger(moduleContext.getConfigMap(),
                        KAFKA_STORAGE_PAYLOAD_SIZE_KEY, MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)
                        ? Single.just(createOutboundPayloadWithEncodedMessage(encodedMessage,
                        multiRegionMessage.getDestinationTLRegion()))
                        : mpfS3Helper.saveMPFMessageToTransferS3(multiRegionMessage, mpfS3Client)
                        .map(transferS3Key -> createOutboundPayloadWithMessageFile(transferS3Key,
                                multiRegionMessage.getDestinationTLRegion())));
    }

    /**
     * If message TL region fields are not already populated, default to the processed message's destination region
     *
     * @param outgoingMessages         Outgoing messages to set originatingRegion on.
     * @param processedMessageTLRegion Destination region of processed message.
     * @return Updated messages
     */
    public static List<Message> setMessagesTLRegionsIfNeeded(List<Message> outgoingMessages,
                                                             String processedMessageTLRegion) {
        return outgoingMessages.stream()
                .map(outgoingMessage -> setMessageTLRegionsIfNeeded(outgoingMessage, processedMessageTLRegion))
                .collect(Collectors.toList());
    }

    /**
     * If message TL region fields are not already populated, default to the processed message's destination region
     *
     * @param outgoingMessage          Outgoing message to set originatingRegion on.
     * @param processedMessageTLRegion Destination region of processed message.
     * @return Updated message
     */
    public static Message setMessageTLRegionsIfNeeded(Message outgoingMessage, String processedMessageTLRegion) {
        if (StringUtils.isBlank(outgoingMessage.getOriginatingTLRegion())) {
            outgoingMessage.setOriginatingTLRegion(processedMessageTLRegion);
        }
        if (StringUtils.isBlank(outgoingMessage.getDestinationTLRegion())) {
            outgoingMessage.setDestinationTLRegion(processedMessageTLRegion);
        }
        return outgoingMessage;
    }
}
