package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.InternalServerErrorException;

public class InternalKeyMismatchException extends InternalServerErrorException {

    public InternalKeyMismatchException(String message) {
        super(message);
    }

    public InternalKeyMismatchException(String message, Throwable cause) {
        super(message, cause);
    }

    public InternalServerErrorException toInternalServerErrorException() {
        return new InternalServerErrorException(sanitizeMessage(getMessage()), this);
    }

    private static String sanitizeMessage(String message) {
        return message.replaceAll("InternalKeyMismatchException", "InternalServerErrorException");
    }
}
