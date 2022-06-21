package com.tracelink.dnp.sdk.exceptions;

public class TlInstantiationException extends ReflectiveOperationException {

    /**
     * Constructs a new TlInstantiationException.
     *
     * @param message - The detail message
     * @param cause   - The cause
     */
    public TlInstantiationException(String message, Throwable cause) {
        super(message, cause);
    }
}
