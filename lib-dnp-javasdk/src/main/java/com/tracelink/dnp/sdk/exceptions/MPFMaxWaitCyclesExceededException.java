/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.MPFException;

import java.util.Map;

/**
 * Exception thrown when MPF has reached its maxWaitCycles Threshold and cannot further process the polled records.
 *
 * created on 23AUG2023
 */
public class MPFMaxWaitCyclesExceededException extends MPFException {
    public MPFMaxWaitCyclesExceededException(String resourceKey, Map<String, String> errorArgs) {
        super(resourceKey, errorArgs);
    }

    public MPFMaxWaitCyclesExceededException(String resourceKey, Map<String, String> errorArgs, int errorCode) {
        super(resourceKey, errorArgs, errorCode);
    }
}
