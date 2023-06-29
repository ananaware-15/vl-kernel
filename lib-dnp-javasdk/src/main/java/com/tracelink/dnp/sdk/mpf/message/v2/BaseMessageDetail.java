/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.ActionFetchMessageTypeMessageTypeTypeDef;
import java.util.Map;

/**
 * Base message details for S3/kafka storage.
 * Created by alyman on 18Nov2021
 */
public abstract class BaseMessageDetail<M extends BaseMessageDetail<M>> {
    String messageProcessingId;
    String messageType;
    String messageService;
    String stepName;
    long messagePublishedTime;
    long messageProcessingStartedTime;
    boolean isPaused;
    String destinationTLRegion;
    String originatingTLRegion;
    Map<String, String> contextVariables;
    MPFMessageClass messageClass;
    String payloadSchemaName;
    String payloadFile;
    String payload;

    @SuppressWarnings("unchecked")
    private M self() {
        return (M) this;
    }

    /**
     * Gets message processing id.
     *
     * @return the message processing id
     */
    public String getMessageProcessingId() {
        return messageProcessingId;
    }

    /**
     * Sets message processing id.
     *
     * @param messageProcessingId the message processing id
     */
    public void setMessageProcessingId(String messageProcessingId) {
        this.messageProcessingId = messageProcessingId;
    }

    /**
     * With message processing id message.
     *
     * @param messageProcessingId the message processing id
     * @return the message
     */
    public M withMessageProcessingId(String messageProcessingId) {
        this.messageProcessingId = messageProcessingId;
        return self();
    }

    /**
     * Gets message type.
     *
     * @return the message type
     */
    public String getMessageType() {
        return messageType;
    }

    /**
     * Sets message type.
     *
     * @param messageType the message type
     */
    public void setMessageType(String messageType) {
        this.messageType = messageType;
    }

    /**
     * With message type base message detail.
     *
     * @param messageType the message type
     * @return the base message detail
     */
    public M withMessageType(String messageType) {
        this.messageType = messageType;
        return self();
    }

    /**
     * Gets message service.
     *
     * @return the message service
     */
    public String getMessageService() {
        return messageService;
    }

    /**
     * Sets message service.
     *
     * @param messageService the message service
     */
    public void setMessageService(String messageService) {
        this.messageService = messageService;
    }

    /**
     * With message service base message detail.
     *
     * @param messageService the message service
     * @return the base message detail
     */
    public M withMessageService(String messageService) {
        this.messageService = messageService;
        return self();
    }

    /**
     * Gets step name.
     *
     * @return the step name
     */
    public String getStepName() {
        return stepName;
    }

    /**
     * Sets step name.
     *
     * @param stepName the step name
     */
    public void setStepName(String stepName) {
        this.stepName = stepName;
    }

    /**
     * With step name base message detail.
     *
     * @param stepName the step name
     * @return the base message detail
     */
    public M withStepName(String stepName) {
        this.stepName = stepName;
        return self();
    }

    /**
     * Gets message published time.
     *
     * @return the message published time
     */
    public long getMessagePublishedTime() {
        return messagePublishedTime;
    }

    /**
     * Sets message published time.
     *
     * @param messagePublishedTime the message published time
     */
    public void setMessagePublishedTime(long messagePublishedTime) {
        this.messagePublishedTime = messagePublishedTime;
    }

    /**
     * With message published time base message detail.
     *
     * @param messagePublishedTime the message published time
     * @return the base message detail
     */
    public M withMessagePublishedTime(long messagePublishedTime) {
        this.messagePublishedTime = messagePublishedTime;
        return self();
    }

    /**
     * Gets the UTC time that message processing started.
     *
     * @return the UTC time that message processing started
     */
    public long getMessageProcessingStartedTime() {
        return messageProcessingStartedTime;
    }

    /**
     * Sets the UTC time that message processing started
     *
     * @param messageProcessingStartedTime the UTC time that message processing started
     */
    public void setMessageProcessingStartedTime(long messageProcessingStartedTime) {
        this.messageProcessingStartedTime = messageProcessingStartedTime;
    }

    /**
     * With message processing started time base message detail.
     *
     * @param messageProcessingStartedTime the UTC time that message processing started
     * @return the base message detail
     */
    public M withMessageProcessingStartedTime(long messageProcessingStartedTime) {
        this.messageProcessingStartedTime = messageProcessingStartedTime;
        return self();
    }

    /**
     * Is paused boolean.
     *
     * @return the boolean
     */
    public boolean isPaused() {
        return isPaused;
    }

    /**
     * Sets paused.
     *
     * @param paused the paused
     */
    public void setPaused(boolean paused) {
        isPaused = paused;
    }

    /**
     * With paused base message detail.
     *
     * @param paused the paused
     * @return the base message detail
     */
    public M withPaused(boolean paused) {
        isPaused = paused;
        return self();
    }

    /**
     * Gets destination tl region.
     *
     * @return the destination tl region
     */
    public String getDestinationTLRegion() {
        return destinationTLRegion;
    }

    /**
     * Sets destination tl region.
     *
     * @param destinationTLRegion the destination tl region
     */
    public void setDestinationTLRegion(String destinationTLRegion) {
        this.destinationTLRegion = destinationTLRegion;
    }

    /**
     * With destination tl region base message detail.
     *
     * @param destinationTLRegion the destination tl region
     * @return the base message detail
     */
    public M withDestinationTLRegion(String destinationTLRegion) {
        this.destinationTLRegion = destinationTLRegion;
        return self();
    }

    /**
     * Gets originating tl region.
     *
     * @return the originating tl region
     */
    public String getOriginatingTLRegion() {
        return originatingTLRegion;
    }

    /**
     * Sets originating tl region.
     *
     * @param originatingTLRegion the originating tl region
     */
    public void setOriginatingTLRegion(String originatingTLRegion) {
        this.originatingTLRegion = originatingTLRegion;
    }

    /**
     * With originating tl region base message detail.
     *
     * @param originatingTLRegion the originating tl region
     * @return the base message detail
     */
    public M withOriginatingTLRegion(String originatingTLRegion) {
        this.originatingTLRegion = originatingTLRegion;
        return self();
    }

    /**
     * Gets context variables.
     *
     * @return the context variables
     */
    public Map<String, String> getContextVariables() {
        return contextVariables;
    }

    /**
     * Sets context variables.
     *
     * @param contextVariables the context variables
     */
    public void setContextVariables(Map<String, String> contextVariables) {
        this.contextVariables = contextVariables;
    }


    /**
     * With context variables base message detail.
     *
     * @param contextVariables the context variables
     * @return the base message detail
     */
    public M withContextVariables(Map<String, String> contextVariables) {
        this.contextVariables = contextVariables;
        return self();
    }

    /**
     * Gets message class.
     *
     * @return the message class
     */
    public MPFMessageClass getMessageClass() {
        return messageClass;
    }

    /**
     * Sets message class.
     *
     * @param messageClass the message class
     */
    public void setMessageClass(MPFMessageClass messageClass) {
        this.messageClass = messageClass;
    }

    /**
     * With message class base message detail.
     *
     * @param messageClass the message class
     * @return the base message detail
     */
    public M withMessageClass(MPFMessageClass messageClass) {
        this.messageClass = messageClass;
        return self();
    }

    /**
     * With message class base message detail.
     * Auto converts from Redis message type
     *
     * @param messageClass the message class
     * @return the base message detail
     */
    public M withMessageClass(ActionFetchMessageTypeMessageTypeTypeDef.MessageClass messageClass) {
        this.messageClass = MPFMessageClass.valueOf(messageClass.name());
        return self();
    }

    /**
     * Gets payload schema name.
     *
     * @return the payload schema name
     */
    public String getPayloadSchemaName() {
        return payloadSchemaName;
    }

    /**
     * Sets payload schema name.
     *
     * @param payloadSchemaName the payload schema name
     */
    public void setPayloadSchemaName(String payloadSchemaName) {
        this.payloadSchemaName = payloadSchemaName;
    }

    /**
     * With payload schema name base message detail.
     *
     * @param payloadSchemaName the payload schema name
     * @return the base message detail
     */
    public M withPayloadSchemaName(String payloadSchemaName) {
        this.payloadSchemaName = payloadSchemaName;
        return self();
    }

    /**
     * Gets payload file.
     *
     * @return the payload file
     */
    public String getPayloadFile() {
        return payloadFile;
    }

    /**
     * Sets payload file.
     *
     * @param payloadFile the payload file
     */
    public void setPayloadFile(String payloadFile) {
        this.payloadFile = payloadFile;
    }

    /**
     * With payload file base message detail.
     *
     * @param payloadFile the payload file
     * @return the base message detail
     */
    public M withPayloadFile(String payloadFile) {
        this.payloadFile = payloadFile;
        return self();
    }

    /**
     * Gets payload.
     *
     * @return the payload
     */
    public String getPayload() {
        return payload;
    }

    /**
     * Sets payload.
     *
     * @param payload the payload
     */
    public void setPayload(String payload) {
        this.payload = payload;
    }

    /**
     * With payload base message detail.
     *
     * @param payload the payload
     * @return the base message detail
     */
    public M withPayload(String payload) {
        this.payload = payload;
        return self();
    }

    /**
     * Copies the values from one message to another.
     * Allows implementing classes to use this for copying over their values into a sub-type of BaseMessageDetail
     *
     * @param <T> BaseMessageDetail sub-type to copy values from
     * @param <R> BaseMessageDetail sub-type to copy values to
     * @param message The values to copy over
     * @param cloneMessage The recipient for all the values
     * @return cloneMessage with the values from message
     */
    public static <T extends BaseMessageDetail<T>, R extends BaseMessageDetail<R>> R clone(T message, R cloneMessage) {
        return cloneMessage
                .withMessageProcessingId(message.getMessageProcessingId())
                .withMessageType(message.getMessageType())
                .withMessageService(message.getMessageService())
                .withStepName(message.getStepName())
                .withMessagePublishedTime(message.getMessagePublishedTime())
                .withMessageProcessingStartedTime(message.getMessageProcessingStartedTime())
                .withPaused(message.isPaused())
                .withDestinationTLRegion(message.getDestinationTLRegion())
                .withOriginatingTLRegion(message.getOriginatingTLRegion())
                .withContextVariables(message.getContextVariables())
                .withMessageClass(message.getMessageClass())
                .withPayloadSchemaName(message.getPayloadSchemaName())
                .withPayloadFile(message.getPayloadFile())
                .withPayload(message.getPayload());
    }
}
