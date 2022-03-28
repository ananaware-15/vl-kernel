package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageS3Detail;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.Single;

import java.util.List;
import java.util.Optional;

public class ErrorMessageUtils {

    /**
     * Create error message.
     *
     * @param logger               ContextLogger
     * @param messageService       Message Service
     * @param payload              Message Payload
     * @param header               Header
     * @param translateClient      Translate Client
     * @param stack                Message stack
     * @param retrialConfiguration Retrial Config Object
     * @param currentRetryCount    Current retry iteration to publish error message for
     * @return Single Message
     */
    public static Single<Message> createErrorMessage(ContextLogger logger, String messageService,
                                                     TLObject payload, String messageProcessingId,
                                                     long messageProcessingStartedTime,
                                                     HeadersInternalRequestHeaderV2 header,
                                                     Optional<TranslateClient> translateClient,
                                                     List<MessageStackEntry> stack,
                                                     MessageRetrialConfiguration retrialConfiguration,
                                                     int currentRetryCount) {
        return MessageUtils.getMessageType("MPF_DECIDER_ERROR_MESSAGE_TYPE")
                .map(redisMessageType -> MessageUtils.createResponseMessage(logger, "MPF_DECIDER_ERROR_MESSAGE_TYPE",
                                messageService, payload, header, redisMessageType, messageProcessingId,
                                messageProcessingStartedTime, translateClient, stack)
                        .withRetrialConfiguration(retrialConfiguration)
                        .withCurrentRetryCount(currentRetryCount));
//        return MessageUtils.getMessageType("MPF_DECIDER_ERROR_MESSAGE_TYPE")
//                .map(redisMessageType -> MessageUtils.createMessage(logger, "MPF_DECIDER_ERROR_MESSAGE_TYPE",
//                                messageService, payload, header, redisMessageType, messageProcessingId, translateClient, stack)
//                        .withRetrialConfiguration(retrialConfiguration)
//                        .withCurrentRetryCount(currentRetryCount));
    }

    public static Single<Message> createDeciderErrorRequestMessage(ContextLogger logger, String messageType,
                                                                   String messageService,
                                                                   TLObject payload, MPFIntermediateMessageV2 messageV2,
                                                                   Optional<TranslateClient> translateClient,
                                                                   List<MessageStackEntry> stack, long pauseDuration) {
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> (Message) MessageUtils.createNewMessage(stack, messageV2.getUpdatedHeader())
                        .withRetrialConfiguration(messageV2.getMessage().getRetrialConfiguration())
                        .withCurrentRetryCount(messageV2.getMessage().getCurrentRetryCount())
                        .withMessageDelay(pauseDuration)
                        .withS3MessageFile("s3-file-url")
                        .withS3Details(messageV2.getMessage().getS3Details())
                        .withMessageProcessingId(messageV2.getMessage().getMessageProcessingId())
                        .withMessageType(messageType)
                        .withMessageService(messageService)
                        .withMessagePublishedTime(messageV2.getMessage().getMessagePublishedTime())
                        .withMessageProcessingStartedTime(messageV2.getMessage().getMessageProcessingStartedTime())
                        .withPaused(false)
                        .withStepName(null)
                        .withContextVariables(messageV2.getMessage().getContextVariables())
                        .withMessageClass(redisMessageType.getMessageClass())
                        .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                        .withPayload(MessageUtils.getPayload(logger, payload, "sendRequest", translateClient)));
    }
}
