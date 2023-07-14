/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import org.apache.commons.lang.StringUtils;

import static com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper.generateS3KeyForV2Message;

/**
 * Message stack entry for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageStackEntry {
    private String messageProcessingId;
    private String messageType;
    private String messageService;
    private long messagePublishedTime;
    private long messageProcessingStartedTime;
    private String ownerId;
    private String applicationOwnerId;
    private String dataspace;
    private String s3MessageKey;
    private String s3VersionId;
    private String originatingTLRegion;
    private String originatingApplication;

    /**
     * Gets message processing id.
     *
     * @return the message id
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
     * With message id message stack entry.
     *
     * @param messageProcessingId the message processing id
     * @return the message stack entry
     */
    public MessageStackEntry withMessageProcessingId(String messageProcessingId) {
        this.messageProcessingId = messageProcessingId;
        return this;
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
     * With message type message stack entry.
     *
     * @param messageType the message type
     * @return the message stack entry
     */
    public MessageStackEntry withMessageType(String messageType) {
        this.messageType = messageType;
        return this;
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
     * With message service message stack entry.
     *
     * @param messageService the message service
     * @return the message stack entry
     */
    public MessageStackEntry withMessageService(String messageService) {
        this.messageService = messageService;
        return this;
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
     * With message published time message stack entry.
     *
     * @param messagePublishedTime the message published time
     * @return the message stack entry
     */
    public MessageStackEntry withMessagePublishedTime(long messagePublishedTime) {
        this.messagePublishedTime = messagePublishedTime;
        return this;
    }

    /**
     * Gets message processing started time.
     *
     * @return the UTC time that message processing started.
     */
    public long getMessageProcessingStartedTime() {
        return messageProcessingStartedTime;
    }

    /**
     * Sets message processing started time
     *
     * @param messageProcessingStartedTime the UTC time that message processing started.
     */
    public void setMessageProcessingStartedTime(long messageProcessingStartedTime) {
        this.messageProcessingStartedTime = messageProcessingStartedTime;
    }

    /**
     * With message processing started time message stack entry.
     *
     * @param messageProcessingStartedTime the UTC time that message processing started.
     * @return the message stack entry
     */
    public MessageStackEntry withMessageProcessingStartedTime(long messageProcessingStartedTime) {
        this.messageProcessingStartedTime = messageProcessingStartedTime;
        return this;
    }

    /**
     * Gets owner id partition in s3 that message is saved at.
     *
     * @return the owner id
     */
    public String getOwnerId() {
        return ownerId;
    }

    /**
     * Gets owner id if not blank. If it is blank, uses the given default
     *
     * @param defaultOwnerId Owner id to use if the ownerId on the stack entry is blank.
     * @return the owner id
     */
    public String getOwnerId(String defaultOwnerId) {
        return StringUtils.isBlank(ownerId) ? defaultOwnerId : ownerId;
    }

    /**
     * Sets owner id partition in s3 that message is saved at.
     *
     * @param ownerId the owner id
     */
    public void setOwnerId(String ownerId) {
        this.ownerId = ownerId;
    }

    /**
     * With owner id partition in s3 that message is saved at
     *
     * @param ownerId the owner id
     * @return the message stack entry
     */
    public MessageStackEntry withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    /**
     * Gets application owner id for the message.
     *
     * @return the application owner id
     */
    public String getApplicationOwnerId() {
        return applicationOwnerId;
    }

    /**
     * Gets owner id if not blank. If it is blank, uses the given default
     *
     * @param defaultOwnerId Owner id to use if the ownerId on the stack entry is blank.
     * @return the owner id
     */
    public String getApplicationOwnerId(String defaultOwnerId) {
        return StringUtils.isBlank(applicationOwnerId) ? defaultOwnerId : applicationOwnerId;
    }

    /**
     * Sets application owner id of the corresponding message.
     *
     * @param applicationOwnerId the owner id
     */
    public void setApplicationOwnerId(String applicationOwnerId) {
        this.applicationOwnerId = applicationOwnerId;
    }

    /**
     * With application owner id of the corresponding message
     *
     * @param applicationOwnerId the owner id
     * @return the message stack entry
     */
    public MessageStackEntry withApplicationOwnerId(String applicationOwnerId) {
        this.applicationOwnerId = applicationOwnerId;
        return this;
    }

    /**
     * Gets dataspace.
     *
     * @return the dataspace
     */
    public String getDataspace() {
        return dataspace;
    }

    /**
     * Gets dataspace if not blank. If it is blank, uses the given default.
     *
     * @param defaultDataspace Default value to use for dataspace if dataspace is blank on stack entry.
     * @return the dataspace
     */
    public String getDataspace(String defaultDataspace) {
        return StringUtils.isBlank(dataspace) ? defaultDataspace : dataspace;
    }

    /**
     * Sets dataspace.
     *
     * @param dataspace the dataspace
     */
    public void setDataspace(String dataspace) {
        this.dataspace = dataspace;
    }

    /**
     * With dataspace
     *
     * @param dataspace the dataspace
     * @return the message stack entry
     */
    public MessageStackEntry withDataspace(String dataspace) {
        this.dataspace = dataspace;
        return this;
    }

    /**
     * Gets s3 key that message was saved at.
     *
     * @return the s3 message key
     */
    public String getS3MessageKey() {
        return s3MessageKey;
    }

    /**
     * Gets s3 message key. If s3 message key is blank, one will be created based on the state of this MessageStackEntry
     *
     * @param useLegacyKey Boolean to indicate whether a regular key or a legacy key should be generated if key is blank
     * @return the s3 message key
     */
    public String determineS3MessageKey(boolean useLegacyKey) {
        return StringUtils.isBlank(s3MessageKey)
                ? generateS3KeyForV2Message(messageProcessingId, ownerId, messageProcessingStartedTime, dataspace,
                useLegacyKey)
                : s3MessageKey;
    }

    /**
     * Sets s3 key that message was saved at
     *
     * @param s3MessageKey the s3 message key
     */
    public void setS3MessageKey(String s3MessageKey) {
        this.s3MessageKey = s3MessageKey;
    }

    /**
     * With s3 key that message was saved at
     *
     * @param s3MessageKey the s3 message key
     * @return the message stack entry
     */
    public MessageStackEntry withS3MessageKey(String s3MessageKey) {
        this.s3MessageKey = s3MessageKey;
        return this;
    }

    /**
     * Gets s3 version id that message was last saved with.
     *
     * @return the s3 version id
     */
    public String getS3VersionId() {
        return s3VersionId;
    }

    /**
     * Sets s3 version id that message was last saved with.
     *
     * @param s3VersionId the s3 version id
     */
    public void setS3VersionId(String s3VersionId) {
        this.s3VersionId = s3VersionId;
    }

    /**
     * With s3 version id that message was last saved with.
     *
     * @param s3VersionId the s3 version id
     * @return the message stack entry
     */
    public MessageStackEntry withS3VersionId(String s3VersionId) {
        this.s3VersionId = s3VersionId;
        return this;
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
     * With originating tl region message stack entry.
     *
     * @param originatingTLRegion the originating tl region
     * @return the message stack entry
     */
    public MessageStackEntry withOriginatingTLRegion(String originatingTLRegion) {
        this.originatingTLRegion = originatingTLRegion;
        return this;
    }

    /**
     * Gets originating application.
     *
     * @return the originating application
     */
    public String getOriginatingApplication() {
        return originatingApplication;
    }

    /**
     * Sets originating application.
     *
     * @param originatingApplication the originating application
     */
    public void setOriginatingApplication(String originatingApplication) {
        this.originatingApplication = originatingApplication;
    }

    /**
     * With originating application message stack entry.
     *
     * @param originatingApplication the originating application
     * @return the message stack entry
     */
    public MessageStackEntry withOriginatingApplication(String originatingApplication) {
        this.originatingApplication = originatingApplication;
        return this;
    }

    /**
     * Return a deep copy of this MessageStackEntry.
     *
     * @return a deep copy of this MessageStackEntry.
     */
    public MessageStackEntry copy() {
        return new MessageStackEntry()
                .withMessageProcessingId(messageProcessingId)
                .withMessageType(messageType)
                .withMessageService(messageService)
                .withMessagePublishedTime(messagePublishedTime)
                .withMessageProcessingStartedTime(messageProcessingStartedTime)
                .withOwnerId(ownerId)
                .withApplicationOwnerId(applicationOwnerId)
                .withDataspace(dataspace)
                .withS3MessageKey(s3MessageKey)
                .withS3VersionId(s3VersionId)
                .withOriginatingTLRegion(originatingTLRegion)
                .withOriginatingApplication(originatingApplication);
    }
}
