package com.tracelink.dnp.sdk.exceptions;

public class ForbiddenException extends SecurityException {

    /**
     * Creates an ForbiddenException, specifying the user is authorized but does not have permission for the action.
     *
     * @param message - The detailed exception message
     */
    public ForbiddenException(String message) {
        super(message);
    }

    /**
     * Creates an ForbiddenException, specifying the user is authorized but does not have permission for the action.
     *
     * @param message - The detailed exception message
     * @param cause   - The cause of the exception
     */
    public ForbiddenException(String message, Throwable cause) {
        super(message, cause);
    }
}
