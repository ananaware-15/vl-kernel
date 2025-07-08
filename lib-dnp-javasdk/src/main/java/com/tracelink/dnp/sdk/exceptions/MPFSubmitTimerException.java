/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.NonRetryableException;

/**
 * Exception thrown when we want to handle repeated exceptions on timer submissions
 * <p>
 * created on 07JUL2025
 */
public class MPFSubmitTimerException extends NonRetryableException {
    boolean isOriginalErrorRetryable;

    public MPFSubmitTimerException(String message) {
        super(message);
        this.isOriginalErrorRetryable = false;
    }

    public MPFSubmitTimerException(String message, boolean isOriginalErrorRetryable) {
        super(message);
        this.isOriginalErrorRetryable = isOriginalErrorRetryable;
    }

    public boolean isOriginalErrorRetryable() {
        return isOriginalErrorRetryable;
    }

    public void setOriginalErrorRetryable(boolean originalErrorRetryable) {
        isOriginalErrorRetryable = originalErrorRetryable;
    }
}
