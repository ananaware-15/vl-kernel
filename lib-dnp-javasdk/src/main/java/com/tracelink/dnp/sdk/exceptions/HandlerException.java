package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.sdk.events.impl.HandlerReturn;
import io.vertx.reactivex.core.eventbus.Message;

import java.util.List;
import java.util.Map;

public class HandlerException extends Exception {

    private HandlerReturn handlerReturn;

    public HandlerException(HandlerReturn handlerReturn) {
        super(handlerReturn.getResponseMsg());
        this.handlerReturn = handlerReturn;
    }

    public String getHandlerName() {
        return handlerReturn.getHandlerName();
    }

    public String getResponseMsg() {
        return handlerReturn.getResponseMsg();
    }

    public List<Throwable> getErrors() {
        return handlerReturn.getErrors();
    }

    public Map<String, Object> getErrorArguments() {
        return handlerReturn.getErrorArguments();
    }

    public String getErrorCode() {
        return handlerReturn.getErrorCode();
    }

    public String getExceptionName() {
        return handlerReturn.getExceptionName();
    }

    public boolean isFailed() {
        return handlerReturn.isFailed();
    }

    public Message<String> getEvent() {
        return handlerReturn.getEvent();
    }

    public String getErrResourceKey() {
        return handlerReturn.getErrResourceKey();
    }

}
