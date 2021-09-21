/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.github.jknack.handlebars.internal.text.StringEscapeUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Util class for activity message
 */
public class ActivityMessageUtils {
    private static final Pattern PATTERN = Pattern.compile("i18n.(.)*?i18n", Pattern.MULTILINE);

    /**
     * The method to create a new MessageInternal instance according to the previous MessageInternal
     * and the TLActivityMessageReturnSuccess
     *
     * @param logger - contextlogger to log errors
     * @param translateCl - translateClient to translateKeys
     * @param mpfIntermidateMessage - the previous MessageInternal instance
     * @param successMsg         - TLActivityMessageReturnSuccess
     * @return a new MessageInternal instance
     */
    public static Single<MessageInternal> createActivityMessageInternal(ContextLogger logger,
                                                                        Optional<TranslateClient> translateCl,
                                                                        MPFIntermidateMessage mpfIntermidateMessage,
                                                                        TLActivityMessageReturnSuccess successMsg) {

        MessageInternal preMessageInternal = mpfIntermidateMessage.getMessageInternal();
        if (translateCl.isPresent()) {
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
                        messageInternal.setPayload(translatePayloadAct(Json.encode(successMsg.getResponsePayload())
                                .onFailure(error -> logger.error("Error occurred during "
                                        + "createActivityMessageInternal encoding of translated payload:", error))
                                .orElseThrow(IllegalArgumentException::new),translateCl.get()));
                        messageInternal.setMpfContextInternal(preMessageInternal.getMpfContextInternal());
                        return messageInternal;
                    });
        } else {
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
                        messageInternal.setPayload(Json.encode(successMsg.getResponsePayload())
                                .orElseThrow(IllegalArgumentException::new));
                        messageInternal.setMpfContextInternal(preMessageInternal.getMpfContextInternal());
                        return messageInternal;
                    });
        }
    }

    /**
     * @param payload       the response payload.
     * @param translateClient    solutionId associated with the request.
     *
     * @return the translated payload or the same payload if there is an error.
     */
    public static String translatePayloadAct(String payload, TranslateClient translateClient) {
        Matcher matcher = PATTERN.matcher(payload);
        String[] finalKeys = new String[0];
        while (matcher.find()) {
            finalKeys = ArrayUtils.addAll(finalKeys, StringUtils.split(matcher.group(), " "));
        }
        if (ArrayUtils.isNotEmpty(finalKeys)) {
            Map<String, String> translatedMap = translateClient.translate(finalKeys);
            translatedMap.forEach((key, value) -> translatedMap.put(key, StringEscapeUtils.escapeJson(value)));
            return StringUtils.replaceEach(payload, finalKeys, translatedMap.values()
                    .toArray(new String[0]));
        } else {
            return payload;
        }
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
                    mpfHeaderInternal.setMessageClass(MPFMessageClass.RESPONSE);
                    mpfHeaderInternal.setPublishTime(MessageUtils.getTimeNow());
                    return mpfHeaderInternal;
                });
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
