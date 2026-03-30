/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.MPFException;

/**
 * Exception thrown when post-processing or handling an error and an additional exception is encountered.
 */
public class MPFPostProcessingException extends MPFException {
    public MPFPostProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}
