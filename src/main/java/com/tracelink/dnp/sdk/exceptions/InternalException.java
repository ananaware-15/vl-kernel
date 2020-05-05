package com.tracelink.dnp.sdk.exceptions;

public class InternalException extends RuntimeException {

    public InternalException(String errmsg) {
        super(errmsg);
    }

    public InternalException(Throwable throwable) {
        super(throwable);
    }

    public InternalException(String errmsg, Throwable throwable) {
        super(errmsg,throwable);
    }
}
