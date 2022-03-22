package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.Single;

import java.util.List;
import java.util.Optional;

public class ErrorMessageUtils {

    /**
     * Create error message.
     *
     * @param logger ContextLogger
     * @param messageService Message Service
     * @param payload Message Payload
     * @param header Header
     * @param messageProcessingId MessageProcessingId
     * @param translateClient Translate Client
     * @param stack Message stack
     * @return Single Message
     */
    public static Single<Message> createErrorMessage(ContextLogger logger, String messageService,
                                                     TLObject payload, HeadersInternalRequestHeaderV2 header,
                                                     String messageProcessingId,
                                                     Optional<TranslateClient> translateClient,
                                                     List<MessageStackEntry> stack) {
        return MessageUtils.getMessageType("MPF_DECIDER_ERROR_MESSAGE_TYPE")
                .map(redisMessageType -> MessageUtils.createMessage(logger, "MPF_DECIDER_ERROR_MESSAGE_TYPE",
                        messageService, payload, header, redisMessageType, Guid.type1(), messageProcessingId,
                        translateClient, stack));
    }
}
