/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.wv.common.util.Guid;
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
