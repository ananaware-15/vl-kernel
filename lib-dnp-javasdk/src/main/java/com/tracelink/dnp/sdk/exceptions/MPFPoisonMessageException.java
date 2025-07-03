/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.NonRetryableException;

/**
 * Exception thrown when a poison message is received
 *
 * Created on 3JUL2025
 */
public class MPFPoisonMessageException extends NonRetryableException {
    /**
     * Constructor
     *
     * @param message Error Message
     */
    public MPFPoisonMessageException(String message) {
        super(message);
    }
}
