package com.tracelink.dnp.sdk.exceptions;

public class GatewayTimeoutException extends RuntimeException {

    /**
     * Creates an GatewayTimeoutException, for when the server was acting as a gateway or proxy
     * and did not receive a timely response from the upstream server.
     *
     * @param message - The detailed exception message
     */
    public GatewayTimeoutException(String message) {
        super(message);
    }

    /**
     * Creates an GatewayTimeoutException, for when the server was acting as a gateway or proxy
     * and did not receive a timely response from the upstream server.
     *
     * @param message - The detailed exception message
     * @param cause   - The cause of the exception
     */
    public GatewayTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
