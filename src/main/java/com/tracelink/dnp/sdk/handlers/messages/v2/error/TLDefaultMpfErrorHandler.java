/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.error;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.ErrorArguments;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;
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
                String initiatingMessageType = message.getPayload().getData().getInitiatingMessageType();
                String initiatingPayload = message.getPayload().getData().getInitiatingPayload();
                return MPFConfigRetriever.getInstance().getConfigForMessageType(initiatingMessageType)
                        .flatMap(messageType -> getPayloadForRetry(dnpContextRx,
                                message.getMessageProcessingId(), initiatingPayload,
                                messageType.getPayloadSchemaName()))
                        .flatMap(updatedInitiatingPayload ->
                                getDeciderReturnForRetry(dnpContextRx, updatedInitiatingPayload, message));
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
            SingleMessage<EnvironmentManagerMpfErrorPayloadV1> message) {
        MessageRetrialConfiguration retrialConfiguration = message.getPayloadWrapper().getRetryConfiguration();
        String initiatingMessageType = message.getPayload().getData().getInitiatingMessageType();
        final TLDeciderReturnV2 resp = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withContextVariables(message.getContextVariables());
        long waitIntervalSecs = retrialConfiguration.getParkBackOffInSeconds() * 2
                * message.getPayload().getData().getCurrentRetryCount();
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
        timer.withPayload(new Json().decodeValueRelaxed(payloadForRetry, GenericTLObject.class)
                        .orElseThrow(err -> new RuntimeException("Default Message Error handler: error decoding"
                                + " message payload", err)))
                .withMessageType(initiatingMessageType);
        resp.withTimer(timer);

        return Single.just(resp);
    }

    /**
     * Build MPFException from error payload.
     *
     * @param context      Context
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

    /**
     * Create name of timer for retrying a failed request message, using message processing id for uniqueness.
     *
     * @param messageProcessingId Message processing id of error message for which the timer is being created.
     * @return Name to use for timer to retry failed request message.
     */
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

    /**
     * Get the payload to use for retrying failed request message.
     * Generates new presigned urls for any presigned url fields on the initiating payload to ensure they don't expire
     *
     * @param contextRx                   DNP context
     * @param messageProcessingId         Message processing id for error message
     * @param initiatingPayload           Initiating payload of error payload to refresh
     * @param initiatingPayloadSchemaName Payload schema name associated with initiating message type for error
     * @return Initiating payload updated with newly generate presigned urls for any non-empty presigned url fields.
     */
    private Single<String> getPayloadForRetry(DnpContextRx contextRx, String messageProcessingId,
                                              String initiatingPayload, String initiatingPayloadSchemaName) {
        return MessageUtils.getPayloadToUpdateForIncomingMessage(initiatingPayload, initiatingPayloadSchemaName)
                .flatMap(payloadAndSchemaNameToUpdate ->
                        regeneratePresignedUrlsOnPayload(contextRx, messageProcessingId,
                                payloadAndSchemaNameToUpdate.getLeft(), payloadAndSchemaNameToUpdate.getRight())
                            .andThen(Single.defer(() ->
                                    Single.just(Json.encode(payloadAndSchemaNameToUpdate.getLeft()).get())))
                            .flatMap(updatedInnerPayload -> MessageUtils.getUpdatedPayloadForIncomingMessage(
                                    initiatingPayload, payloadAndSchemaNameToUpdate.getRight(), updatedInnerPayload)));
    }

    /**
     * Update a given payload's presigned url fields with new presigned urls.
     *
     * @param dnpContextRx        DNP context
     * @param messageProcessingId Message processing id of message with paylaod being updated
     * @param payload             Payload object to update
     * @param payloadSchemaName   Schema name of payload being updated
     * @return Completable once all presigned url fields of the payload have been updated.
     */
    private Completable regeneratePresignedUrlsOnPayload(DnpContextRx dnpContextRx, String messageProcessingId,
                                                         Map<String, Object> payload, String payloadSchemaName) {
        return Completable.merge(MPFPayloadScanner.getInstance()
                .findAllNonBlankPresignedUrlFields(payload, payloadSchemaName, dnpContextRx.log())
                .stream()
                .map(fieldName -> regeneratePresignedUrlOnPayload(dnpContextRx, fieldName,
                        MPFS3Helper.generateDestinationS3KeyForPresignedUrl(
                                fieldName, messageProcessingId, payloadSchemaName),
                        payload, payloadSchemaName))
                .collect(Collectors.toList()));
    }

    /**
     * For a given presignedUrl field, copy the presigned url to an accessible location and generate a new presigned url
     *
     * @param dnpContextRx          DNP context
     * @param presignedUrlFieldPath Path to a payload field suffixed with presignedUrl
     * @param tempKeyRelative       Key relative to copy presigned url to before generating a new presigned url
     * @param payload               Payload object map containing presigned url field to update
     * @param payloadSchemaName     Schema name of payload to update
     * @return Completable once payload object is updated with regenerated presignedUrl.
     */
    private Completable regeneratePresignedUrlOnPayload(DnpContextRx dnpContextRx, String presignedUrlFieldPath,
                                                        String tempKeyRelative, Map<String, Object> payload,
                                                        String payloadSchemaName) {
        return MPFS3Helper.getPresignedUrlAndContainingObject(presignedUrlFieldPath, payload, payloadSchemaName)
                .flatMapCompletable(presignedUrlAndNestedObject -> dnpContextRx.worldview().s3().copyPresignedURLObject(
                                presignedUrlAndNestedObject.getMiddle(), S3TypeEnum.STATIC, tempKeyRelative)
                        .flatMap(ign -> dnpContextRx.worldview().s3().generatePresignedUrlV2(
                                S3PresignedToGetRequest.builder()
                                        .withS3Type(S3TypeEnum.STATIC)
                                        .withSignatureValidityInMins(MPFS3Client.PRESIGNED_URL_EXPIRATION_IN_MINS)
                                        .withKeyRelative(tempKeyRelative)
                                        .build()))
                        .flatMapCompletable(presignedUrl -> Completable.fromAction(() ->
                                presignedUrlAndNestedObject.getRight().put(
                                        presignedUrlAndNestedObject.getLeft(), presignedUrl))))
                .onErrorResumeNext(err -> Completable.fromAction(() -> dnpContextRx.log().warn("Failed to refresh "
                        + "presignedUrl field {} in default decider message error handler {}. Will attempt to retry"
                        + " message using given pre-signed url")));
    }
}
