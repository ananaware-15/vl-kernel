package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.wv.client.exception.WvClientException;

public class WvConfigException extends WvClientException {

    /**
     * An Exception to indicate the config info for worldview clients is invalid
     *
     * @param message - The detailed exception message
     */
    public WvConfigException(String message) {
        super(message);
    }

    /**
     * An Exception to indicate the config info for worldview clients is invalid
     *
     * @param message - The detailed exception message
     * @param cause   - The cause of the exception
     */
    public WvConfigException(String message, Throwable cause) {
        super(message, cause);
    }
}
