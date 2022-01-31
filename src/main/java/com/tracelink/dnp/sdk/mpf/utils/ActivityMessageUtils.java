/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import org.apache.commons.lang3.StringUtils;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.translatePayloadAct;

/**
 * Util class for activity message
 */
public class ActivityMessageUtils {

    /**
     * The method to create a new MessageInternal instance according to the previous MessageInternal
     * and the TLActivityMessageReturnSuccess
     *
     * @param logger - contextlogger to log errors
     * @param translateCl - translateClient to translateKeys
     * @param mpfIntermediateMessage - the previous MessageInternal instance
     * @param successMsg         - TLActivityMessageReturnSuccess
     * @return a new MessageInternal instance
     */
    public static Single<MessageInternal> createActivityMessageInternal(ContextLogger logger,
                                                                        Optional<TranslateClient> translateCl,
                                                                        MPFIntermediateMessageV1 mpfIntermediateMessage,
                                                                        TLActivityMessageReturnSuccess successMsg) {

        MessageInternal preMessageInternal = mpfIntermediateMessage.getMessageInternal();
        return Single.fromCallable(() -> {
            if (StringUtils.isEmpty(successMsg.getMessageType()) || successMsg.getResponsePayload() == null) {
                String errMsg = "Invalid TLActivityMessageReturnSuccess, message type or payload is empty";
                throw new MPFBadRequestException(errMsg);
            } else {
                return MessageUtils.updateMPFContextForHistory(preMessageInternal);
            }
        }).flatMap(messageInternal -> generateMPFHeaderForActivity(messageInternal, successMsg.getMessageType()))
                .map(mpfHeaderInternal -> {
                    MessageInternal messageInternal = new MessageInternal();
                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    messageInternal.setDnpMessageHeaderInternal(preMessageInternal.getDnpMessageHeaderInternal());
                    messageInternal.setPayload(
                            translateCl.isEmpty() ? Json.encode(successMsg.getResponsePayload())
                                    .onFailure(error -> logger.error("Error occurred during "
                                                    + "createActivityMessageInternal encoding of translated payload:",
                                            error))
                                    .orElseThrow(IllegalArgumentException::new) :
                                    translatePayloadAct(Json.encode(successMsg.getResponsePayload())
                                            .onFailure(error -> logger.error("Error occurred during "
                                                    + "createActivityMessageInternal encoding of translated"
                                                    + " payload:", error))
                                            .orElseThrow(IllegalArgumentException::new), translateCl.get()));
                    messageInternal.setMpfContextInternal(preMessageInternal.getMpfContextInternal());
                    return messageInternal;
                });
    }


    /**
     * The method to create MPF header from activity return
     *
     * @param messageInternal - MessageInternal
     * @param messageType     - message type
     * @return Single of a new MPFHeaderInternal object
     */
    private static Single<MPFHeaderInternal> generateMPFHeaderForActivity(MessageInternal messageInternal,
                                                                          String messageType) {
        MPFContextInternal mpfContextInternal = messageInternal.getMpfContextInternal();
        MessageUtils.bumpUpMessageVersion(mpfContextInternal);
        // Pop the latest entry from stack for the caller
        List<MPFStackEntryInternal> stack = mpfContextInternal.getMpfStackInternal().getStack();
        stack.sort(Comparator.comparingInt(MPFStackEntryInternal::getSequenceNumber));
        MPFStackEntryInternal latestEntry = stack.remove(stack.size() - 1);

        MPFHeaderInternal oldHeader = messageInternal.getMpfHeaderInternal();
        return MessageUtils.getPayloadSchemaNameForMessageType(messageType)
                .map(payloadSchema -> {
                    MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchema);
                    mpfHeaderInternal.setMessageKeyId(oldHeader.getMessageKeyId());
                    mpfHeaderInternal.setDestinationMessageService(latestEntry.getReturnMessageService());
                    mpfHeaderInternal.setInputMessageType(messageType);
                    mpfHeaderInternal.setMessageClass(MPFMessageClass.ACTIVITY_RESPONSE);
                    mpfHeaderInternal.setPublishTime(MessageUtils.getTimeNow());
                    return mpfHeaderInternal;
                });
    }

    /**
     * Gets the message service from the top of the stack.
     *
     * @param message - Message
     * @return message service from top of stack
     */
    public static String getMessageServiceFromStack(Message message) {
        // Pop the latest entry from stack for the caller
        List<MessageStackEntry> stack = message.getStack();
        MessageStackEntry latestEntry = stack.remove(stack.size() - 2);
        return latestEntry.getMessageService();
    }

    /**
     * Function to handle Activity Message return
     *
     * @return - TLActivityMessageReturnSuccess or the corresponding single error if its an error return
     */
    public static Function<TLActivityMessageReturn,
            Single<TLActivityMessageReturnSuccess>> handleActivityMessageReturn() {
        return activityMessageReturn -> {
            if (activityMessageReturn == null) {
                return Single.error(new MPFBadRequestException("TLActivityMessageReturn is empty"));
            } else if (activityMessageReturn.isError()) {
                TLMessageErrorResponse errorResponse
                        = ((TLActivityMessageReturnError) activityMessageReturn).getErrorResponse();
                return Single.error(MPFErrorHandlingUtil
                        .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
            } else {
                return Single.fromCallable(() -> (TLActivityMessageReturnSuccess) activityMessageReturn);
            }
        };
    }
}
