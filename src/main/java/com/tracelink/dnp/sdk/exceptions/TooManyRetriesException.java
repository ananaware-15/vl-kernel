package com.tracelink.dnp.sdk.exceptions;

public class TooManyRetriesException extends RuntimeException {

    public TooManyRetriesException(Throwable cause) {
        super(cause.getMessage(), cause);
    }
}
