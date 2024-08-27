/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.error;

import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.DEFAULT_MAX_BACKOFF_IN_SECONDS;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.DEFAULT_USE_LINEAR_BACKOFF;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.MAX_BACKOFF_IN_SECONDS;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.USE_LINEAR_BACKOFF;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.DEFAULT_ERROR_CODE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.IS_RETRYABLE_BY_DEFAULT;

/**
 * Default Message Error Handler Implementation.
 *
 * @author Alex Stucki Created on 28MAR2022
 */
public class TLDefaultMpfErrorHandler implements
        TLErrorMessageHandlerRxV2<SingleMessage<EnvironmentManagerMpfErrorPayloadV2>> {

    private final Optional<String> timerName;
    private final Optional<Long> waitInterval;

    /**
     * Default constructor. Used for straight default behavior with no timer name or wait interval overrides.
     */
    public TLDefaultMpfErrorHandler() {
        timerName = Optional.empty();
        waitInterval = Optional.empty();
    }

    /**
     * Constructor used to create instance that will use overridden timer name and wait interval.
     *
     * @param timerName     Name to use for retry timer.
     * @param waitInterval  Wait interval to use for retry
     */
    public TLDefaultMpfErrorHandler(String timerName, Long waitInterval) {
        this.timerName = Optional.ofNullable(timerName);
        this.waitInterval = Optional.ofNullable(waitInterval);
    }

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
                                                    SingleMessage<EnvironmentManagerMpfErrorPayloadV2> message) {
        dnpContextRx.log().debug("PNW ID for TLDefaultMpfErrorHandler {}",
                dnpContextRx.headers().event().processNetworkId());
        MessageRetrialConfiguration retrialConfiguration = message.getPayloadWrapper().getRetryConfiguration();
        if (message.getPayloadWrapper().getMessageError().isRetryableError()) {
            if (message.getPayload().getData().getCurrentRetryCount() <= retrialConfiguration.getMaxRetryCount()) {
                return getDeciderReturnForRetry(dnpContextRx, message.getPayload().getData().getInitiatingPayload(),
                        message);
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
     * Get decider return that will retry the failed request message.
     *
     * @param dnpContextRx    DNP context
     * @param payloadForRetry Payload to use for retrying failed request message
     * @param message         Error message being processed
     * @return Single of decider return with timer to retry failed request message
     */
    private Single<TLDeciderReturnV2> getDeciderReturnForRetry(
            DnpContextRx dnpContextRx, String payloadForRetry,
            SingleMessage<EnvironmentManagerMpfErrorPayloadV2> message) {
        MessageRetrialConfiguration retrialConfiguration = message.getPayloadWrapper().getRetryConfiguration();
        String initiatingMessageType = message.getPayload().getData().getInitiatingMessageType();
        final TLDeciderReturnV2 resp = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withContextVariables(message.getContextVariables());
        boolean linearBackoffConfig = dnpContextRx.configuration()
                .getValue(USE_LINEAR_BACKOFF, DEFAULT_USE_LINEAR_BACKOFF, Boolean.class);
        int maxBackoffInSeconds = (int) dnpContextRx.configuration()
                .getValue(MAX_BACKOFF_IN_SECONDS, DEFAULT_MAX_BACKOFF_IN_SECONDS, Integer.class);
        long waitIntervalSecs;
        if (linearBackoffConfig) {
            waitIntervalSecs = waitInterval.orElse(calculateWaitIntervalSecs(message,
                    message.getPayload().getData().getCurrentRetryCount(),
                    message.getPayloadWrapper().getRetryConfiguration().getParkBackOffInSeconds()));
        } else {
            waitIntervalSecs = waitInterval.orElse(calculateExpWaitIntervalSecs(message, message
                    .getPayload().getData().getCurrentRetryCount(), message.getPayloadWrapper()
                    .getRetryConfiguration().getParkBackOffInSeconds()));
            if (waitIntervalSecs > maxBackoffInSeconds) {
                waitIntervalSecs = maxBackoffInSeconds;
            }
        }
        dnpContextRx.log().info("Default Error Message Handler Invoked for messageType: {} and "
                        + "messageService: {} with messageProcessingId: {} This is retry attempt {} of max "
                        + "{} with wait interval of {} seconds",
                initiatingMessageType,
                message.getPayload().getData().getInitiatingMessageService(),
                message.getMessageProcessingId(),
                message.getPayload().getData().getCurrentRetryCount(),
                retrialConfiguration.getMaxRetryCount(),
                waitIntervalSecs);
        String initiatingProcessNetworkId = message.getPayload().getData().getProcessNetworkId();
        dnpContextRx.log().debug("initiatingProcessNetworkId {}", initiatingProcessNetworkId);
        MessageOptions messageOptions = new AdminMessageOptions()
                .withDestinationRegion(message.getPayloadWrapper().getOriginatingTLRegion())
                .withRetrialConfiguration(retrialConfiguration)
                // Timer requests for out-of-pod retries sent from the default error message handler use the partition
                // group that was used on the request message that failed.
                .withPartitionGroupConfiguration(
                        new PartitionGroupConfiguration()
                                .withPartitionGroupName(message.getPayload().getData().getInitiatingPartitionGroup())
                );
        if (StringUtils.isNotBlank(initiatingProcessNetworkId)) {
            messageOptions.withHeadersOverride(new EventClientRx.HeadersOverride()
                    .withProcessNetworkId(initiatingProcessNetworkId));
        }

        String timerName = this.timerName.orElse(createTimerName(message));

        messageOptions.setUseOriginalMessageProcessingId(true);
        TLTimerMessageV2 timer = new TLTimerMessageV2()
                .withMsUntilExecute(waitIntervalSecs * 1000)
                .withMessageOptions(messageOptions)
                .withRecurInterval(0)
                .withTimerName(timerName)
                .withMessageService(message.getPayload().getData().getInitiatingMessageService())
                .withMessageType(initiatingMessageType);

        return Json.IMPL.decodeValueRelaxed(payloadForRetry, GenericTLObject.class)
                .mapException(err -> new RuntimeException("Default Message Error handler: error decoding"
                        + " message payload", err))
                .map(timer::withPayload)
                .map(resp::withTimer)
                .toSingle();
    }

    /**
     * Build MPFException from error payload.
     *
     * @param context      Context
     * @param errorPayload Error Payload
     * @return MPF Exception
     */
    private MPFException getMPFException(DnpContextRx context, EnvironmentManagerMpfErrorPayloadV2 errorPayload) {
        int errorCode = DEFAULT_ERROR_CODE;
        try {
            errorCode = Integer.parseInt(errorPayload.getData().getErrorCode());
        } catch (NumberFormatException nfe) {
            context.log().warn("Error parsing the error code: " + errorPayload.getData().getErrorCode(), nfe);
        }

        List<String> errorArgs = errorPayload.getData().getErrorArgs().stream()
                .map(args -> args.getKey() + ":" + args.getValue())
                .collect(Collectors.toList());
        if (context.configuration().getValue(IS_RETRYABLE_BY_DEFAULT, false, Boolean.class)) {
            return new NonRetryableException(errorArgs.toString());
        }
        return new MPFException(Json.encode(errorArgs).orElse(errorArgs.toString()), errorCode);
    }
}
