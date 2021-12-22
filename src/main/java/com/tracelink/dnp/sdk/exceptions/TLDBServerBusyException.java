package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;

import java.util.Map;

public class TLDBServerBusyException extends ServiceTemporaryUnavailableException {

    public TLDBServerBusyException(Map<String, String> errorArgs) {
        super(errorArgs);
    }

    /**
     * Construct TLDBServerBusyException.
     *
     * @param msg - Message
     */
    @Deprecated
    public TLDBServerBusyException(String msg) {
        super(msg);
    }

    /**
     * Construct TLDBServerBusyException.
     *
     * @param msg   - Message
     * @param cause - Cause
     */
    @Deprecated
    public TLDBServerBusyException(String msg, Throwable cause) {
        super(msg, cause);
    }
}
