package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.AccessDeniedException;

public class UnauthorizedException extends AccessDeniedException {

    /**
     * Creates an UnauthorizedException, specifying the user is not authorized for the current action.
     *
     * @param message - The detailed exception message
     */
    public UnauthorizedException(String message) {
        super(message);
    }

    /**
     * Creates an UnauthorizedException, specifying the user is not authorized for the current action.
     *
     * @param message - The detailed exception message
     * @param cause   - The cause of the exception
     */
    public UnauthorizedException(String message, Throwable cause) {
        super(message, cause);
    }
}
