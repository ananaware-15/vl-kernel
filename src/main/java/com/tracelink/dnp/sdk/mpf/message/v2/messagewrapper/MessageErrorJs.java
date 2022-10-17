/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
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

    @JsFunction(description = "Gets time.", parameters = {},
            returnType = @JsReturnType(type = Number.class, description = "the time"))
    @HostAccess.Export
    public long getTime() {
        return time;
    }

    @JsFunction(description = "Gets error code.", parameters = {},
            returnType = @JsReturnType(type = String.class, description = "the error code"))
    @HostAccess.Export
    public String getErrorCode() {
        return errorCode;
    }

    @JsFunction(description = "Gets error message.", parameters = {},
            returnType = @JsReturnType(type = String.class, description = "the error message"))
    @HostAccess.Export
    public String getErrorMessage() {
        return errorMessage;
    }

    @JsFunction(description = "Gets error localization key.", parameters = {},
            returnType = @JsReturnType(type = String.class, description = "the error localization key"))
    @HostAccess.Export
    public String getErrorLocalizationKey() {
        return errorLocalizationKey;
    }

    @JsFunction(description = "Gets error args.", parameters = {},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "the error args"))
    @HostAccess.Export
    public Map<String, String> getErrorArgs() {
        return errorArgs;
    }

    @JsFunction(description = "Set the time the error occurred.",
            parameters = {
                    @JsParameter(type = Number.class,
                            name = "time",
                            description = "time the error occurred")},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void setTime(long time) {
        this.time = time;
    }

    @JsFunction(description = "Set the error code.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "errorCode",
                            description = "error code")},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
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

    @JsFunction(description = "Set the errorMessage.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "errorMessage",
                            description = "error message")},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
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

    @JsFunction(description = "Set the errorLocalizationKey.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "errorLocalizationKey",
                            description = "error localization key")},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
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

    @JsFunction(description = "Set the errorArgs.",
            parameters = {
                    @JsParameter(type = GenericTLObject.class,
                            name = "errorArgs",
                            description = "error args")},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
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

    @JsFunction(description = "Get the exceptionClass.", parameters = {},
            returnType = @JsReturnType(type = String.class, description = "class name"))
    @HostAccess.Export
    public String getExceptionClass() {
        return exceptionClass;
    }

    @JsFunction(description = "Set the exceptionClass value.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "exceptionClass",
                            description = "exception class")},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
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

    @JsFunction(description = "Get the value for retryableError.", parameters = {},
            returnType = @JsReturnType(type = Boolean.class, description = "isRetryableError"))
    @HostAccess.Export
    public boolean isRetryableError() {
        return retryableError;
    }

    @JsFunction(description = "Set the value for retryableError.",
            parameters = {
                    @JsParameter(type = Boolean.class,
                            name = "isRetryableError",
                            description = "whether the error is retryable")},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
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
