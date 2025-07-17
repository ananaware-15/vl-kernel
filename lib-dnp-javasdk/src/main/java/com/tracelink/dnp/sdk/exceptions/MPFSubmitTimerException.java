/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.NonRetryableException;

/**
 * Exception thrown when we want to handle retryable exceptions on timer submissions
 * <p>
 * created on 07JUL2025
 */
public class MPFSubmitTimerException extends NonRetryableException {
    public MPFSubmitTimerException(String message) {
        super(message);
    }
}
