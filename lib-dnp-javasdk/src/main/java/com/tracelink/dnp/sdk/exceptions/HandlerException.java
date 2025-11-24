package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.events.impl.HandlerReturn;
import io.vertx.reactivex.core.eventbus.Message;
import org.redisson.client.RedisTimeoutException;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;

public class HandlerException extends Exception {

    private final HandlerReturn handlerReturn;

    public HandlerException(HandlerReturn handlerReturn) {
        super(handlerReturn.getResponseMsg());
        this.handlerReturn = handlerReturn;
    }

    public HandlerException(Throwable cause) {
        super(cause);
        this.handlerReturn = new HandlerReturn(convertToDnpException(cause));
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

    private static DnpException convertToDnpException(Throwable cause) {
        if (!(cause instanceof DnpException)) {
            if (cause instanceof TimeoutException || cause instanceof RedisTimeoutException) {
                cause = new ServiceTemporaryUnavailableException(cause.getMessage(), cause);
            } else {
                String msg = cause != null ? cause.getMessage() : "Internal Server Error";
                cause = new InternalServerErrorException(msg, cause);
            }
        }
        return (DnpException) cause;
    }
}
