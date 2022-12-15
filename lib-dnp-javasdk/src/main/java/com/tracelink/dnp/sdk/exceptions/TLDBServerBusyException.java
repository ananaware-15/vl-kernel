package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;

import java.util.Map;

public class TLDBServerBusyException extends ServiceTemporaryUnavailableException {

    /**
     * Construct TLDBServerBusyException.
     *
     * @param msg - Message
     */
    public TLDBServerBusyException(String msg) {
        super(msg);
    }

    /**
     * Construct TLDBServerBusyException.
     *
     * @param msg   - Message
     * @param cause - Cause
     */
    public TLDBServerBusyException(String msg, Throwable cause) {
        super(msg, cause);
    }
}
