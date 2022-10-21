/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import org.graalvm.polyglot.HostAccess;

import java.util.HashMap;
import java.util.Map;

/**
 * Message Error information for Javascript handlers.
 * Created by jpowell on 05Oct2022
 */
@JsClass(displayName = "MessageError")
public class MessageErrorJs {
    private long time;
    private String errorCode;
    private String errorMessage;
    private String errorLocalizationKey;
    private String exceptionClass;
    private Map<String, String> errorArgs;
    private boolean retryableError;

    /**
     * Default Constructor.
     */
    public MessageErrorJs() {
        this.errorArgs = new HashMap<>();
    }

    /**
     * Constructor based on corresponding Java object.
     *
     * @param messageError Message error information
     */
    public MessageErrorJs(MessageError messageError) {
        this.time = messageError.getTime();
        this.errorCode = messageError.getErrorCode();
        this.errorMessage = messageError.getErrorMessage();
        this.errorLocalizationKey = messageError.getErrorLocalizationKey();
        this.exceptionClass = messageError.getExceptionClass();
        this.errorArgs = messageError.getErrorArgs();
        this.retryableError = messageError.isRetryableError();
    }

    @HostAccess.Export
    @JsProperty(type = String.class, name = "time", description = "Gets the time of error")
    @JsonProperty("time")
    public long getTime() {
        return time;
    }

    @HostAccess.Export
    @JsProperty(type = String.class, name = "errorCode", description = "Gets the errorCode")
    @JsonProperty("errorCode")
    public String getErrorCode() {
        return errorCode;
    }

    @HostAccess.Export
    @JsProperty(type = String.class, name = "errorMessage", description = "Gets the errorMessage")
    @JsonProperty("errorMessage")
    public String getErrorMessage() {
        return errorMessage;
    }

    @HostAccess.Export
    @JsProperty(type = String.class, name = "errorLocalizationKey", description = "Gets the errorLocalizationKey")
    @JsonProperty("errorLocalizationKey")
    public String getErrorLocalizationKey() {
        return errorLocalizationKey;
    }

    @HostAccess.Export
    @JsProperty(type = Map.class, name = "errorArgs", description = "Gets the errorArgs")
    @JsonProperty("errorArgs")
    public Map<String, String> getErrorArgs() {
        return errorArgs;
    }

    @HostAccess.Export
    @JsProperty(type = void.class, name = "time", description = "sets the time")
    @JsonProperty("time")
    public void setTime(long time) {
        this.time = time;
    }

    @HostAccess.Export
    @JsProperty(type = void.class, name = "errorCode", description = "sets the errorCode")
    @JsonProperty("errorCode")
    public void setErrorCode(String errorCode) {
        this.errorCode = errorCode;
    }

    @JsFunction(description = "Set error code and return this object.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "errorCode",
                            description = "error code")},
            returnType = @JsReturnType(type = MessageErrorJs.class, description = "MessageError"))
    @HostAccess.Export
    public MessageErrorJs withErrorCode(String errorCode) {
        this.errorCode = errorCode;
        return this;
    }

    @HostAccess.Export
    @JsProperty(type = void.class, name = "errorMessage", description = "sets the errorMessage")
    @JsonProperty("errorMessage")
    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    @JsFunction(description = "Set the errorMessage and return this object.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "errorMessage",
                            description = "error message")
            },
            returnType = @JsReturnType(type = Long.class, description = "MessageError"))
    @HostAccess.Export
    public MessageErrorJs withErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
        return this;
    }

    @HostAccess.Export
    @JsProperty(type = void.class, name = "errorLocalizationKey", description = "sets the errorLocalizationKey")
    @JsonProperty("errorLocalizationKey")
    public void setErrorLocalizationKey(String errorLocalizationKey) {
        this.errorLocalizationKey = errorLocalizationKey;
    }

    @JsFunction(description = "Set the errorLocalizationKey and return this object.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "errorLocalizationKey",
                            description = "error localization key")},
            returnType = @JsReturnType(type = MessageErrorJs.class, description = "MessageError"))
    @HostAccess.Export
    public MessageErrorJs withErrorLocalizationKey(String errorLocalizationKey) {
        this.errorLocalizationKey = errorLocalizationKey;
        return this;
    }

    @HostAccess.Export
    @JsProperty(type = void.class, name = "errorArgs", description = "sets the errorArgs")
    @JsonProperty("errorArgs")
    public void setErrorArgs(Map<String, String> errorArgs) {
        this.errorArgs = errorArgs;
    }

    /**
     * Set the errorArgs and return this object.
     *
     * @param errorArgs error args
     * @return MessageError
     */
    @JsFunction(description = "Set the errorArgs and return this object.",
            parameters = {
                    @JsParameter(type = GenericTLObject.class,
                            name = "errorArgs",
                            description = "error args")},
            returnType = @JsReturnType(type = MessageErrorJs.class, description = "the time"))
    @HostAccess.Export
    public MessageErrorJs withErrorArgs(Map<String, String> errorArgs) {
        this.errorArgs = errorArgs;
        return this;
    }

    @JsFunction(description = "Add a single argument to the error args.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "key",
                            description = "Map key"),
                    @JsParameter(type = String.class,
                            name = "value",
                            description = "Map value")},
            returnType = @JsReturnType(type = MessageErrorJs.class, description = "MessageError"))
    @HostAccess.Export
    public MessageErrorJs withErrorArg(String key, String value) {
        errorArgs.put(key, value);
        return this;
    }

    @HostAccess.Export
    @JsProperty(type = String.class, name = "exceptionClass", description = "Gets the exceptionClass")
    @JsonProperty("exceptionClass")
    public String getExceptionClass() {
        return exceptionClass;
    }

    @HostAccess.Export
    @JsProperty(type = void.class, name = "exceptionClass", description = "sets the exceptionClass")
    @JsonProperty("exceptionClass")
    public void setExceptionClass(String exceptionClass) {
        this.exceptionClass = exceptionClass;
    }

    @JsFunction(description = "Set the exceptionClass value and return this object.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "exceptionClass",
                            description = "exception class")},
            returnType = @JsReturnType(type = MessageErrorJs.class, description = "MessageError"))
    @HostAccess.Export
    public MessageErrorJs withExceptionClass(String exceptionClass) {
        this.exceptionClass = exceptionClass;
        return this;
    }

    @HostAccess.Export
    @JsProperty(type = Boolean.class, name = "retryableError", description = "Gets the retryableError value")
    @JsonProperty("retryableError")
    public boolean isRetryableError() {
        return retryableError;
    }

    @HostAccess.Export
    @JsProperty(type = void.class, name = "retryableError", description = "sets the retryableError value")
    @JsonProperty("retryableError")
    public void setRetryableError(boolean isRetryableError) {
        this.retryableError = isRetryableError;
    }

    @JsFunction(description = "Set the value for retryableError and return this object.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "isRetryableError",
                            description = "whether the error is retryable.")},
            returnType = @JsReturnType(type = MessageErrorJs.class, description = "this MessageError"))
    @HostAccess.Export
    public MessageErrorJs withIsRetryableError(boolean isRetryableError) {
        this.retryableError = isRetryableError;
        return this;
    }
}
