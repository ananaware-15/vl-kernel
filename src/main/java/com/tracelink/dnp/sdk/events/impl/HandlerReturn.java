package com.tracelink.dnp.sdk.events.impl;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.exceptions.DnpException;
import io.vertx.reactivex.core.eventbus.Message;

import java.util.List;

public class HandlerReturn {

    private final String handlerName;
    private final String responseMsg;
    private final List<Throwable> errors;
    private  String exceptionName;
    @Deprecated
    private String errorCode;
    private final boolean failed;
    private final Message<String> event;

    /**
     * Represents the response of an event handler.
     *
     * @param handlerName - Name of event handler
     * @param responseMsg - Json response
     * @param event - Event that contains reply callback
     */
    public HandlerReturn(Message<String> event, String handlerName, String responseMsg) {
        this.handlerName = handlerName;
        this.responseMsg = responseMsg;
        this.errors = Lists.newArrayList();
        this.errorCode = null;
        this.exceptionName = null;
        this.failed = false;
        this.event = event;
    }

    /**
     * Represents the response of an event handler.
     *
     * @param handlerName - Name of event handler
     * @param errors      - List of errors
     * @param responseMsg - Json response
     * @param errorCode   - Error code
     * @param event - Event that contains reply callback
     */
    public HandlerReturn(Message<String> event, String handlerName, List<Throwable> errors,
                         String responseMsg, String errorCode) {
        this.handlerName = handlerName;
        this.errors = errors;
        this.responseMsg = responseMsg;
        this.errorCode = errorCode;
        this.exceptionName = "";
        this.failed = true;
        this.event = event;
    }

    /**
     * Represents the response of an event handler.
     *
     * @param handlerName - Name of event handler
     * @param errors      - List of errors
     * @param responseMsg - Json response
     * @param exception   - DnpException
     * @param event - Event that contains reply callback
     */
    public HandlerReturn(Message<String> event, String handlerName, List<Throwable> errors,
                         String responseMsg, DnpException exception) {
        this.handlerName = handlerName;
        this.errors = errors;
        this.responseMsg = responseMsg;
        this.errorCode = "";
        this.exceptionName = exception.getClass().getSimpleName();
        this.failed = true;
        this.event = event;
    }

    /**
     * Represents the response of an event handler.
     *
     * @param handlerName - Name of event handler
     * @param errors      - List of errors
     * @param responseMsg - Json response
     * @param event - Event that contains reply callback
     */
    public HandlerReturn(Message<String> event, String handlerName, List<Throwable> errors, String responseMsg) {
        this.handlerName = handlerName;
        this.errors = errors;
        this.responseMsg = responseMsg;
        this.failed = true;
        this.event = event;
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
}
