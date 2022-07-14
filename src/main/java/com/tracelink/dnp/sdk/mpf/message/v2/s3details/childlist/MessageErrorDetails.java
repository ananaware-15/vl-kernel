/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist;

import com.tracelink.dnp.api.messages.v2.payload.MessageError;

import java.util.Map;

/**
 * Message error details for message stored in S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageErrorDetails {
    private long time;
    private String errorCode;
    private String errorMessage;
    private String errorLocalizationKey;
    private String exceptionClass;
    private Map<String, String> errorArgs;

    /**
     * Default constructor
     */
    public MessageErrorDetails() {}

    /**
     * Get new MessageErrorDetails from MessageError.
     *
     * @param messageError obj to build from.
     */
    public MessageErrorDetails(MessageError messageError) {
        time = messageError.getTime();
        errorCode = messageError.getErrorCode();
        errorMessage = messageError.getErrorMessage();
        errorLocalizationKey = messageError.getErrorLocalizationKey();
        errorArgs = messageError.getErrorArgs();
        exceptionClass = messageError.getExceptionClass();
    }

    /**
     * Gets time.
     *
     * @return the time
     */
    public long getTime() {
        return time;
    }

    /**
     * Sets time.
     *
     * @param time the time
     */
    public void setTime(long time) {
        this.time = time;
    }

    /**
     * With time message error details.
     *
     * @param time the time
     * @return the message error details
     */
    public MessageErrorDetails withTime(long time) {
        this.time = time;
        return this;
    }

    /**
     * Gets error code.
     *
     * @return the error code
     */
    public String getErrorCode() {
        return errorCode;
    }

    /**
     * Sets error code.
     *
     * @param errorCode the error code
     */
    public void setErrorCode(String errorCode) {
        this.errorCode = errorCode;
    }

    /**
     * With error code message error details.
     *
     * @param errorCode the error code
     * @return the message error details
     */
    public MessageErrorDetails withErrorCode(String errorCode) {
        this.errorCode = errorCode;
        return this;
    }

    /**
     * Gets error message.
     *
     * @return the error message
     */
    public String getErrorMessage() {
        return errorMessage;
    }

    /**
     * Sets error message.
     *
     * @param errorMessage the error message
     */
    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    /**
     * With error message message error details.
     *
     * @param errorMessage the error message
     * @return the message error details
     */
    public MessageErrorDetails withErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
        return this;
    }

    /**
     * Gets error localization key.
     *
     * @return the error localization key
     */
    public String getErrorLocalizationKey() {
        return errorLocalizationKey;
    }

    /**
     * Sets error localization key.
     *
     * @param errorLocalizationKey the error localization key
     */
    public void setErrorLocalizationKey(String errorLocalizationKey) {
        this.errorLocalizationKey = errorLocalizationKey;
    }

    /**
     * With error localization key message error details.
     *
     * @param errorLocalizationKey the error localization key
     * @return the message error details
     */
    public MessageErrorDetails withErrorLocalizationKey(String errorLocalizationKey) {
        this.errorLocalizationKey = errorLocalizationKey;
        return this;
    }

    /**
     * Gets error args.
     *
     * @return the error args
     */
    public Map<String, String> getErrorArgs() {
        return errorArgs;
    }

    /**
     * Sets error args.
     *
     * @param errorArgs the error args
     */
    public void setErrorArgs(Map<String, String> errorArgs) {
        this.errorArgs = errorArgs;
    }

    /**
     * With error args message error details.
     *
     * @param errorArgs the error args
     * @return the message error details
     */
    public MessageErrorDetails withErrorArgs(Map<String, String> errorArgs) {
        this.errorArgs = errorArgs;
        return this;
    }

    /**
     * Gets the exception class.
     *
     * @return the exception class
     */
    public String getExceptionClass() {
        return exceptionClass;
    }

    /**
     * Set the exception class.
     *
     * @param exceptionClass the exception class
     */
    public void setExceptionClass(String exceptionClass) {
        this.exceptionClass = exceptionClass;
    }

    /**
     * Set exception class and return Message Error Details.
     *
     * @param exceptionClass the exception class
     * @return the message error details
     */
    public MessageErrorDetails withExceptionClass(String exceptionClass) {
        this.exceptionClass = exceptionClass;
        return this;
    }
}
