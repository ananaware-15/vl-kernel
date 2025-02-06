/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import java.util.Map;
import com.tracelink.dnp.api.exceptions.NonRetryableException;

/**
 * Exception thrown when MPF cannot process the polled record and is using a wait cycle.
 *
 * created on 06Dec2024
 */
public class MPFWaitCycleException extends NonRetryableException {
    public MPFWaitCycleException(String resourceKey, Map<String, String> errorArgs) {
        super(resourceKey, errorArgs);
    }
}