package com.tracelink.tde.sdk.exceptions;


public class BadGatewayException extends RuntimeException {

    /**
     * Creates an BadGatewayException, for when the server was acting as a gateway or proxy
     * and received an invalid response from the upstream server.
     *
     * @param message - The detailed exception message
     */
    public BadGatewayException(String message) {
        super(message);
    }

    /**
     * Creates an BadGatewayException, for when the server was acting as a gateway or proxy
     * and received an invalid response from the upstream server.
     *
     * @param message - The detailed exception message
     * @param cause   - The cause of the exception
     */
    public BadGatewayException(String message, Throwable cause) {
        super(message, cause);
    }
}
