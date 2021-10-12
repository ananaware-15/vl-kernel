package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.DnpException;

public class PrefixLookupException extends DnpException {

    /**
     * An Exception to indicate a route prefix lookup failed
     *
     * @param message - The detailed exception message
     */
    public PrefixLookupException(String message) {
        super(message);
    }

    /**
     * An Exception to indicate a route prefix lookup failed
     *
     * @param message - The detailed exception message
     * @param cause   - The cause of the exception
     */
    public PrefixLookupException(String message, Throwable cause) {
        super(message, cause);
    }
}
