/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.NonRetryableException;

import java.util.Map;

/**
 * A NonRetryableException for IllegalArgumentException during message processing, so that no retries will occur.
 *
 * @author astucki
 */
public class MPFIllegalArgumentException extends NonRetryableException {
    public MPFIllegalArgumentException(String resourceKey, Map<String, String> errorArgs) {
        super(resourceKey, errorArgs);
    }

    public MPFIllegalArgumentException(String message) {
        super(message);
    }

    public MPFIllegalArgumentException(String message, Throwable cause) {
        super(message, cause);
    }
}
