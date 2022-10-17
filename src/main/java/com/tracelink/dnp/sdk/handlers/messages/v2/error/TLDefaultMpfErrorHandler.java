/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.error;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.ErrorArguments;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.DEFAULT_ERROR_CODE;


/**
 * Default Message Error Handler Implementation.
 *
 * @author Alex Stucki Created on 28MAR2022
 */
public class TLDefaultMpfErrorHandler implements
        TLErrorMessageHandlerRxV2<SingleMessage<EnvironmentManagerMpfErrorPayloadV1>> {

    /**
     * Default handler for MPF Error Messages. Examines the message's retrial configuration and current retry count
     * to determine if the message should be retried and the delay before the message will be resent. If maxRetryCount
     * has not been exceeded, the handler will publish the original message that ended in error back to the message
     * service (could be same pod or another) with calculated delay amount. If the maxRetryCount has been exceeded, a
     * new exception will be thrown.
     *
     * @param dnpContextRx the dnp context DNP Context RX
     * @param message      the message Incoming error message
     * @return Decider Return
     */
    @Override
    public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                    SingleMessage<EnvironmentManagerMpfErrorPayloadV1> message) {
        dnpContextRx.log().debug("PNW ID for TLDefaultMpfErrorHandler {}",
                dnpContextRx.headers().event().processNetworkId());
        MessageRetrialConfiguration retrialConfiguration = message.getPayloadWrapper().getRetryConfiguration();
        if (message.getPayloadWrapper().getMessageError().isRetryableError()) {
            if (message.getPayload().getData().getCurrentRetryCount() <= retrialConfiguration.getMaxRetryCount()) {
                final TLDeciderReturnV2 resp = new TLDeciderReturnV2()
                        .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                        .withContextVariables(message.getContextVariables());
                long waitIntervalSecs = retrialConfiguration.getParkBackOffInSeconds() * 2
                        * message.getPayload().getData().getCurrentRetryCount();
                dnpContextRx.log().info("Default Error Message Handler Invoked for messageType: {} and "
                                + "messageService: {} with messageProcessingId: {} This is retry attempt {} of max "
                                + "{} with wait interval of {} seconds",
                        message.getPayload().getData().getInitiatingMessageType(),
                        message.getPayload().getData().getInitiatingMessageService(),
                        message.getMessageProcessingId(),
                        message.getPayload().getData().getCurrentRetryCount(),
                        retrialConfiguration.getMaxRetryCount(),
                        waitIntervalSecs);
                String initiatingProcessNetworkId = message.getPayload().getData().getProcessNetworkId();
                dnpContextRx.log().debug("initiatingProcessNetworkId {}", initiatingProcessNetworkId);
                MessageOptions messageOptions = new MessageOptions()
                        .withRetrialConfiguration(retrialConfiguration);
                if (StringUtils.isNotBlank(initiatingProcessNetworkId)) {
                    messageOptions.withHeadersOverride(new EventClientRx.HeadersOverride()
                            .withProcessNetworkId(initiatingProcessNetworkId));
                }
                TLTimerMessageV2 timer = new TLTimerMessageV2()
                        .withMsUntilExecute(waitIntervalSecs * 1000)
                        .withMessageOptions(messageOptions)
                        .withRecurInterval(0)
                        .withTimerName(createTimerName(message.getMessageProcessingId()))
                        .withMessageService(message.getPayload().getData().getInitiatingMessageService());
                timer.withPayload(new Json().decodeValueRelaxed(message.getPayload().getData().getInitiatingPayload(),
                                        GenericTLObject.class)
                                .orElseThrow(err -> new RuntimeException("Default Message Error handler: error decoding"
                                        + " message payload", err)))
                        .withMessageType(message.getPayload().getData().getInitiatingMessageType());
                resp.withTimer(timer);

                return Single.just(resp);
            } else {
                dnpContextRx.log().error("Default Error Message Handler. Retry count: {} has exceeded "
                                + "maxRetryCount: {} for messageProcessingId: {}",
                        message.getPayload().getData().getCurrentRetryCount(),
                        retrialConfiguration.getMaxRetryCount(), message.getMessageProcessingId());

                return Single.error(getMPFException(dnpContextRx, message.getPayload()));
            }
        } else {
            dnpContextRx.log().error("Default Error Message Handler. Error is not retry-able for "
                            + "messageProcessingId: {}", message.getMessageProcessingId());
            return Single.error(getMPFException(dnpContextRx, message.getPayload()));
        }
    }

    /**
     * Build MPFException from error payload.
     *
     * @param context Context
     * @param errorPayload Error Payload
     * @return MPF Exception
     */
    private MPFException getMPFException(DnpContextRx context, EnvironmentManagerMpfErrorPayloadV1 errorPayload) {
        int errorCode = DEFAULT_ERROR_CODE;
        try {
            errorCode = Integer.parseInt(errorPayload.getData().getErrorCode());
        } catch (NumberFormatException nfe) {
            context.log().warn("Error parsing the error code: " + errorPayload.getData().getErrorCode(), nfe);
        }
        return new MPFException(errorPayload.getData().getErrorArgs().stream()
                .collect(Collectors.toMap(ErrorArguments::getKey, ErrorArguments::getValue)), errorCode);
    }

    private String createTimerName(String messageProcessingId) {
        // This regex will get all the characters after the first colon
        // For example mpf-test:negative-decider-messageService-PROCESS-14b4fed0-e280-11ec-8b73-3763639a2dd2
        // the "mpf-test:" will be trimmed since colons are illegal characters for timer names
        Pattern pattern = Pattern.compile("^.*:(.*)");
        Matcher matcher = pattern.matcher(messageProcessingId);
        String timerName;
        if (matcher.find()) {
            timerName = matcher.group(1);
        } else {
            timerName = DnpUtils.uuid();
        }
        return timerName;
    }
}
