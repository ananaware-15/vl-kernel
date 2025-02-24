/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.NonRetryableException;

/**
 * Exception thrown when MPF cannot process the polled record and is using a wait cycle.
 * <p>
 * created on 06Feb2025
 */
public class MPFWaitCycleException extends NonRetryableException {
    public MPFWaitCycleException(String message) {
        super(message);
    }
}