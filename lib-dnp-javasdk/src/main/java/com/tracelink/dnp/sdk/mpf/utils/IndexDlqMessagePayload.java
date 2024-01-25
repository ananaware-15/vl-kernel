/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.TLObject;

// TODO: Remove and replace with modeled object
@JsonInclude(JsonInclude.Include.NON_NULL)
public class IndexDlqMessagePayload implements TLObject {
    @JsonProperty("messageFilePreSignedUrl")
    private String messageFilePreSignedUrl;
    @JsonProperty("failedAtApp")
    private String failedAtApp;
    @JsonProperty("failedAtTime")
    private long failedAtTime;
    @JsonProperty("exceptionClass")
    private String exceptionClass;
    @JsonProperty("errorMessage")
    private String errorMessage;
    @JsonProperty("dlqTopicName")
    private String dlqTopicName;
    @JsonProperty("messageType")
    private String messageType;
    @JsonProperty("messageService")
    private String messageService;
    @JsonProperty("messageClass")
    private String messageClass;
    @JsonProperty("messageProcessingId")
    private String messageProcessingId;
    @JsonProperty("mpfS3MessageKey")
    private String mpfS3MessageKey;
    @JsonProperty("ownerId")
    private String ownerId;
    @JsonProperty("contextualOwnerId")
    private String contextualOwnerId;
    @JsonProperty("publishingApp")
    private String publishingApp;
    @JsonProperty("messagePublishedTime")
    private long messagePublishedTime;

    @JsonProperty("messageFilePreSignedUrl")
    public String getMessageFilePreSignedUrl() {
        return messageFilePreSignedUrl;
    }

    @JsonProperty("messageFilePreSignedUrl")
    public void setMessageFilePreSignedUrl(String messageFilePreSignedUrl) {
        this.messageFilePreSignedUrl = messageFilePreSignedUrl;
    }

    @JsonProperty("failedAtApp")
    public String getFailedAtApp() {
        return failedAtApp;
    }

    @JsonProperty("failedAtApp")
    public void setFailedAtApp(String failedAtApp) {
        this.failedAtApp = failedAtApp;
    }

    @JsonProperty("failedAtTime")
    public long getFailedAtTime() {
        return failedAtTime;
    }

    @JsonProperty("failedAtTime")
    public void setFailedAtTime(long failedAtTime) {
        this.failedAtTime = failedAtTime;
    }

    @JsonProperty("exceptionClass")
    public String getExceptionClass() {
        return exceptionClass;
    }

    @JsonProperty("exceptionClass")
    public void setExceptionClass(String exceptionClass) {
        this.exceptionClass = exceptionClass;
    }

    @JsonProperty("errorMessage")
    public String getErrorMessage() {
        return errorMessage;
    }

    @JsonProperty("errorMessage")
    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    @JsonProperty("dlqTopicName")
    public String getDlqTopicName() {
        return dlqTopicName;
    }

    @JsonProperty("dlqTopicName")
    public void setDlqTopicName(String dlqTopicName) {
        this.dlqTopicName = dlqTopicName;
    }

    @JsonProperty("messageType")
    public String getMessageType() {
        return messageType;
    }

    @JsonProperty("messageType")
    public void setMessageType(String messageType) {
        this.messageType = messageType;
    }

    @JsonProperty("messageService")
    public String getMessageService() {
        return messageService;
    }

    @JsonProperty("messageService")
    public void setMessageService(String messageService) {
        this.messageService = messageService;
    }

    @JsonProperty("messageClass")
    public String getMessageClass() {
        return messageClass;
    }

    @JsonProperty("messageClass")
    public void setMessageClass(String messageClass) {
        this.messageClass = messageClass;
    }

    @JsonProperty("messageProcessingId")
    public String getMessageProcessingId() {
        return messageProcessingId;
    }

    @JsonProperty("messageProcessingId")
    public void setMessageProcessingId(String messageProcessingId) {
        this.messageProcessingId = messageProcessingId;
    }

    @JsonProperty("mpfS3MessageKey")
    public String getMpfS3MessageKey() {
        return mpfS3MessageKey;
    }

    @JsonProperty("mpfS3MessageKey")
    public void setMpfS3MessageKey(String mpfS3MessageKey) {
        this.mpfS3MessageKey = mpfS3MessageKey;
    }

    @JsonProperty("ownerId")
    public String getOwnerId() {
        return ownerId;
    }

    @JsonProperty("ownerId")
    public void setOwnerId(String ownerId) {
        this.ownerId = ownerId;
    }

    @JsonProperty("contextualOwnerId")
    public String getContextualOwnerId() {
        return contextualOwnerId;
    }

    @JsonProperty("contextualOwnerId")
    public void setContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
    }

    @JsonProperty("publishingApp")
    public String getPublishingApp() {
        return publishingApp;
    }

    @JsonProperty("publishingApp")
    public void setPublishingApp(String publishingApp) {
        this.publishingApp = publishingApp;
    }

    @JsonProperty("messagePublishedTime")
    public long getMessagePublishedTime() {
        return messagePublishedTime;
    }

    @JsonProperty("messagePublishedTime")
    public void setMessagePublishedTime(long messagePublishedTime) {
        this.messagePublishedTime = messagePublishedTime;
    }

    public IndexDlqMessagePayload withMessageFilePresignedUrl(String messageFilePreSignedUrl) {
        this.messageFilePreSignedUrl = messageFilePreSignedUrl;
        return this;
    }

    public IndexDlqMessagePayload withFailedAtApp(String failedAtApp) {
        this.failedAtApp = failedAtApp;
        return this;
    }

    public IndexDlqMessagePayload withFailedAtTime(long failedAtTime) {
        this.failedAtTime = failedAtTime;
        return this;
    }

    public IndexDlqMessagePayload withExceptionClass(String exceptionClass) {
        this.exceptionClass = exceptionClass;
        return this;
    }

    public IndexDlqMessagePayload withErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
        return this;
    }

    public IndexDlqMessagePayload withDlqTopicName(String dlqTopicName) {
        this.dlqTopicName = dlqTopicName;
        return this;
    }

    public IndexDlqMessagePayload withMessageType(String messageType) {
        this.messageType = messageType;
        return this;
    }

    public IndexDlqMessagePayload withMessageService(String messageService) {
        this.messageService = messageService;
        return this;
    }

    public IndexDlqMessagePayload withMessageClass(String messageClass) {
        this.messageClass = messageClass;
        return this;
    }

    public IndexDlqMessagePayload withMessageProcessingId(String messageProcessingId) {
        this.messageProcessingId = messageProcessingId;
        return this;
    }

    public IndexDlqMessagePayload withMpfS3MessageKey(String mpfS3MessageKey) {
        this.mpfS3MessageKey = mpfS3MessageKey;
        return this;
    }

    public IndexDlqMessagePayload withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    public IndexDlqMessagePayload withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    public IndexDlqMessagePayload withPublishingApp(String publishingApp) {
        this.publishingApp = publishingApp;
        return this;
    }

    public IndexDlqMessagePayload withMessagePublishedTime(long messagePublishedTime) {
        this.messagePublishedTime = messagePublishedTime;
        return this;
    }
}
