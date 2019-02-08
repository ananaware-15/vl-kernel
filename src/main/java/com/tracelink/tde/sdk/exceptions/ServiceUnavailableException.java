package com.tracelink.tde.sdk.exceptions;

public class ServiceUnavailableException extends RuntimeException {

    /**
     * Creates an ServiceUnavailableException, for when the server is currently unavailable.
     *
     * @param message - The detailed exception message
     */
    public ServiceUnavailableException(String message) {
        super(message);
    }

    /**
     * Creates an ServiceUnavailableException, for when the server is currently unavailable.
     *
     * @param message - The detailed exception message
     * @param cause   - The cause of the exception
     */
    public ServiceUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
