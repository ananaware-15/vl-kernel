package com.tracelink.dnp.sdk.events.impl;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.exceptions.DnpException;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;

public class HandlerReturn {

    private final String handlerName;
    private final String responseMsg;
    private final List<Throwable> errors;
    private final boolean failed;
    private final Message<String> event;
    private final String exceptionName;
    @Deprecated
    private final String errorCode;
    private final Map<String, Object> errorArguments;
    private final String errResourceKey;

    /**
     * Represents the response of an event handler.
     *
     * @param handlerName - Name of event handler
     * @param errors      - List of errors
     * @param responseMsg - Json response
     * @param errorCode   - Error code
     * @param event       - Event that contains reply callback
     */
    public HandlerReturn(Message<String> event, String handlerName, List<Throwable> errors,
                         String responseMsg, String errorCode) {
        this.handlerName = handlerName;
        this.errors = errors;
        this.responseMsg = responseMsg;
        this.errorCode = errorCode;
        this.exceptionName = StringUtils.EMPTY;
        this.failed = true;
        this.event = event;
        this.errorArguments = Maps.newHashMap();
        this.errResourceKey = StringUtils.EMPTY;
    }

    /**
     * Represents the response of an event handler.
     *
     * @param handlerName - Name of event handler
     * @param errors      - List of errors
     * @param responseMsg - Json response
     * @param exception   - DnpException
     * @param event       - Event that contains reply callback
     */
    public HandlerReturn(Message<String> event, String handlerName, List<Throwable> errors,
                         String responseMsg, DnpException exception) {
        this.handlerName = handlerName;
        this.errors = errors;
        this.responseMsg = StringUtils.defaultString(responseMsg);
        // TODO Replace this with this.errorCode = exception.getClass().getSimpleName();
        this.errorCode = StringUtils.EMPTY;
        // TODO Replace this.exceptionName = StringUtils.join(exception.getClass().getPackageName(), ".",
        //                exception.getClass().getSimpleName());, once Error Templates are ready to be uploaded to RM
        this.exceptionName = exception.getExceptionName();
        this.errorArguments = Maps.newHashMap(exception.getErrorArgs());
        this.failed = true;
        this.event = event;
        this.errResourceKey = StringUtils.defaultString(exception.getResourceKey());
    }

    /**
     * Represents the response of an event handler.
     *
     * @param handlerName - Name of event handler
     * @param errors      - List of errors
     * @param responseMsg - Json response
     * @param event       - Event that contains reply callback
     */
    public HandlerReturn(Message<String> event, String handlerName, List<Throwable> errors, String responseMsg) {
        this.handlerName = handlerName;
        this.errors = errors;
        this.responseMsg = responseMsg;
        this.failed = true;
        this.event = event;
        this.exceptionName = StringUtils.EMPTY;
        this.errorCode = StringUtils.EMPTY;
        this.errorArguments = Maps.newHashMap();
        this.errResourceKey = StringUtils.EMPTY;
    }

    public String getHandlerName() {
        return handlerName;
    }

    public String getResponseMsg() {
        return responseMsg;
    }

    public List<Throwable> getErrors() {
        return errors;
    }

    public Map<String, Object> getErrorArguments() {
        return errorArguments;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public String getExceptionName() {
        return exceptionName;
    }


    public boolean isFailed() {
        return failed;
    }

    public Message<String> getEvent() {
        return event;
    }

    public String getErrResourceKey() {
        return this.errResourceKey;
    }
}
