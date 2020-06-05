package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.InternalServerErrorException;

public class InternalKeyMismatchException extends InternalServerErrorException {

    public InternalKeyMismatchException(String message, Throwable cause) {
        super(message, cause);
    }
}
