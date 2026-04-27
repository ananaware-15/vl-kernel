/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv4.MessageFlowStatusTypeDefinition;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv4.MessageServiceManagerTimerMessagePayloadV4;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.Data;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;

import java.util.Objects;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.PARENT_PROCESSING_ID;

/**
 * Class for building timer message payload (v4 vs. v5) based on feature flag.
 */
public class TimerPayloadBuilder {
    private String authZToken;
    private String licensePlate;
    private String localizationCode;
    private String processNetworkIdentifier;
    private String businessObject;
    private String contextualOwner;
    private String ownerIdentifier;
    private String stack;
    private String headerStack;
    private String destinationRegion;
    private Integer maxRetryCount;
    private Integer currentRetryCount;
    private Long parkBackOffInSeconds;
    private PartitionGroupConfiguration partitionGroupConfiguration;
    private String messageKey;
    private String transactionObjectId;
    private String parentProcessingID;
    private String serviceId;
    private TLTimerMessageV2 timerMessage;
    private MessageError messageError;
    private String targetApplication;
    private Long messageProcessingStartedTime;

    public TimerPayloadBuilder withAuthZToken(String authZToken) {
        this.authZToken = authZToken;
        return this;
    }

    public TimerPayloadBuilder withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    public TimerPayloadBuilder withLocalizationCode(String localizationCode) {
        this.localizationCode = localizationCode;
        return this;
    }

    public TimerPayloadBuilder withProcessNetworkIdentifier(String processNetworkIdentifier) {
        this.processNetworkIdentifier = processNetworkIdentifier;
        return this;
    }

    public TimerPayloadBuilder withBusinessObject(String businessObject) {
        this.businessObject = businessObject;
        return this;
    }

    public TimerPayloadBuilder withContextualOwner(String contextualOwner) {
        this.contextualOwner = contextualOwner;
        return this;
    }

    public TimerPayloadBuilder withOwnerIdentifier(String ownerIdentifier) {
        this.ownerIdentifier = ownerIdentifier;
        return this;
    }

    public TimerPayloadBuilder withStack(String stack) {
        this.stack = stack;
        return this;
    }

    public TimerPayloadBuilder withHeaderStack(String headerStack) {
        this.headerStack = headerStack;
        return this;
    }

    public TimerPayloadBuilder withDestinationRegion(String destinationRegion) {
        this.destinationRegion = destinationRegion;
        return this;
    }

    public TimerPayloadBuilder withMaxRetryCount(Integer maxRetryCount) {
        this.maxRetryCount = maxRetryCount;
        return this;
    }

    public TimerPayloadBuilder withCurrentRetryCount(Integer currentRetryCount) {
        this.currentRetryCount = currentRetryCount;
        return this;
    }

    public TimerPayloadBuilder withParkBackOffInSeconds(Long parkBackOffInSeconds) {
        this.parkBackOffInSeconds = parkBackOffInSeconds;
        return this;
    }

    public TimerPayloadBuilder withPartitionGroupConfiguration(
            PartitionGroupConfiguration partitionGroupConfiguration) {
        this.partitionGroupConfiguration = partitionGroupConfiguration;
        return this;
    }

    public TimerPayloadBuilder withMessageKey(String messageKey) {
        this.messageKey = messageKey;
        return this;
    }

    public TimerPayloadBuilder withTransactionObjectId(String transactionObjectId) {
        this.transactionObjectId = transactionObjectId;
        return this;
    }

    public TimerPayloadBuilder withParentProcessingID(String parentProcessingID) {
        this.parentProcessingID = parentProcessingID;
        return this;
    }

    public TimerPayloadBuilder withServiceId(String serviceId) {
        this.serviceId = serviceId;
        return this;
    }

    public TimerPayloadBuilder withTimerMessage(TLTimerMessageV2 timerMessage) {
        this.timerMessage = timerMessage;
        return this;
    }

    public TimerPayloadBuilder withMessageError(MessageError messageError) {
        this.messageError = messageError;
        return this;
    }

    public TimerPayloadBuilder withTargetApplication(String targetApplication) {
        this.targetApplication = targetApplication;
        return this;
    }

    public TimerPayloadBuilder withMessageProcessingStartedTime(Long messageProcessingStartedTime) {
        this.messageProcessingStartedTime = messageProcessingStartedTime;
        return this;
    }

    /**
     * Build the MessageServiceManagerTimerMessagePayloadV 4 or 5 based on feature flag.
     *
     * @return Single of MessageServiceManagerTimerMessagePayloadV 4 or 5
     */
    public Single<TLObject> buildTimerPayload() {
        return Json.encode(timerMessage.getPayload()).toSingle()
                .flatMap(payloadJson -> {
                    Long runtAtTime = System.currentTimeMillis() + timerMessage.getMsUntilExecute();
                    Boolean isRecurring = Objects.nonNull(timerMessage.getRecurIntervalType());
                    Long timerRecurInterval = Objects.nonNull(timerMessage.getRecurIntervalType())
                            ? timerMessage.getRecurIntervalType().toMillis(timerMessage.getRecurInterval())
                            : 0L;
                    if (MPFConfigRetriever.getInstance().useServiceIdInTimers()) {
                        return Json.encode(new TimerJsonData()
                                        .withAuthZToken(authZToken)
                                        .withLicensePlate(licensePlate)
                                        .withLocalizationCode(localizationCode)
                                        .withProcessNetworkIdentifier(processNetworkIdentifier)
                                        .withBusinessObject(businessObject)
                                        .withContextualOwner(contextualOwner)
                                        .withOwnerIdentifier(ownerIdentifier)
                                        .withHeaderStack(headerStack)
                                        .withDestinationRegion(destinationRegion)
                                        .withMessageService(timerMessage.getMessageService())
                                        .withMaxRetryCount(maxRetryCount)
                                        .withCurrentRetryCount(currentRetryCount)
                                        .withParkBackOffInSeconds(parkBackOffInSeconds)
                                        .withPartitionGroupConfiguration(partitionGroupConfiguration)
                                        .withMessageKey(messageKey)
                                        .withTransactionObjectId(transactionObjectId)
                                        .withParentProcessingID(parentProcessingID)
                                        .withServiceId(serviceId)
                                        .withTargetApplication(targetApplication)
                                        .withMessageError(messageError)
                                        .withMessageProcessingStartedTime(messageProcessingStartedTime)).toSingle()
                                .map(jsonBlob -> new MessageServiceManagerTimerMessagePayloadV5()
                                        .withData(new Data().withTimerName(timerMessage.getTimerName())
                                                .withMessageType(timerMessage.getMessageType())
                                                .withRunAtTime(runtAtTime)
                                                .withIsRecurring(isRecurring)
                                                .withTimerRecurringInterval(timerRecurInterval)
                                                .withPayload(payloadJson)
                                                .withStack(stack)
                                                .withJsonBlob(jsonBlob)));
                    } else {
                        String partitionGroup = Optional.ofNullable(partitionGroupConfiguration)
                                .map(PartitionGroupConfiguration::getPartitionGroupName)
                                .orElse(null);
                        return Single.just(new MessageServiceManagerTimerMessagePayloadV4()
                                .withData(new com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv4
                                        .Data().withTimerName(timerMessage.getTimerName())
                                        .withMessageType(timerMessage.getMessageType())
                                        .withMessageService(timerMessage.getMessageService())
                                        .withRunAtTime(runtAtTime)
                                        .withIsRecurring(isRecurring)
                                        .withTimerRecurringInterval(timerRecurInterval)
                                        .withPayload(payloadJson)
                                        .withAuthZToken(authZToken)
                                        .withLicensePlate(licensePlate)
                                        .withLocalizationCode(localizationCode)
                                        .withProcessNetworkIdentifier(processNetworkIdentifier)
                                        .withContextualOwner(contextualOwner)
                                        .withMessageKey(messageKey)
                                        .withOwnerIdentifier(ownerIdentifier)
                                        .withStack(stack)
                                        .withHeaderStack(headerStack)
                                        .withRegion(destinationRegion)
                                        .withCurrentRetryCount(currentRetryCount)
                                        .withMaxRetryCount(maxRetryCount)
                                        .withParkBackOffInSeconds(parkBackOffInSeconds)
                                        .withTransactionObjectS3FilePath(transactionObjectId)
                                        .withPartitionGroupName(partitionGroup)
                                        .withMessageFlowStatus(new MessageFlowStatusTypeDefinition())
                                        .withMessageProcessingStartedTime(messageProcessingStartedTime)
                                        .withAdditionalProperty(PARENT_PROCESSING_ID, parentProcessingID)));
                    }
                });
    }
}
