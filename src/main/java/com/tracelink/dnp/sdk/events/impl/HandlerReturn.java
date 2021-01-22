package com.tracelink.dnp.sdk.events.impl;

import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.ActionKVPairTypeDef;
import io.vertx.reactivex.core.eventbus.Message;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class HandlerReturn {

    private final String handlerName;
    private final String responseMsg;
    private final List<Throwable> errors;
    private final boolean failed;
    private final Message<String> event;
    private String exceptionName;
    @Deprecated
    private String errorCode;
    private List<ActionKVPairTypeDef> errorArguments;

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
     * @param event       - Event that contains reply callback
     */
    public HandlerReturn(Message<String> event, String handlerName, List<Throwable> errors,
                         String responseMsg, DnpException exception) {
        this.handlerName = handlerName;
        this.errors = errors;
        this.responseMsg = responseMsg;
        this.errorCode = exception.getClass().getSimpleName();
        // TODO: Replace this.exceptionName = StringUtils.join(exception.getClass().getPackageName(), ".",
        //                exception.getClass().getSimpleName());, once Error Templates are ready to be uploaded to RM
        this.exceptionName = exception.getClass().getSimpleName();
        this.errorArguments = convertErrorArgumentToList(exception.getErrorArgs());
        this.failed = true;
        this.event = event;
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
    }

    private List<ActionKVPairTypeDef> convertErrorArgumentToList(Map<String, String> errorArguments) {
        return errorArguments.entrySet().stream()
                .map(entry -> new ActionKVPairTypeDef()
                        .withKey(entry.getKey())
                        .withValue(entry.getValue()))
                .collect(Collectors.toList());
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

    public List<ActionKVPairTypeDef> getErrorArguments() {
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
}
